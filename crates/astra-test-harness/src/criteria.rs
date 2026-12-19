//! Criterion evaluation.
//!
//! Criteria stack from cheap-to-expensive. Deterministic matchers
//! (tool_called, stderr_contains, exit_code, tools_count) run
//! against the captured `RunOutcome` locally — no provider calls.
//! The `Judger` variant calls into an LLM to score free-form
//! criteria like "did the agent understand the task?".
//!
//! Rationale: when a deterministic criterion fails, the case is
//! already known FAIL and the judger call would waste a provider
//! round-trip. The runner short-circuits accordingly (see
//! `evaluate_all`).

use regex::Regex;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::case::PromptCacheReuseScope;
use crate::explain_capture::primary_execution_cache_groups;
use crate::pipeline_analysis::analyze_pipeline_health;
use crate::runner::RunOutcome;
use crate::session_capture::SessionCapture;

mod work_replacement;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionEventJsonMatch {
    /// Missing fields do not match, even when `equals` is JSON null.
    pub path: String,
    pub equals: serde_json::Value,
    /// Require every matching event to carry a distinct, non-empty string at
    /// this pointer (for example, a child `run_id`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unique_by: Option<String>,
    /// Require the matched event's `run_id` (top-level for step events,
    /// `metadata.run_id` for lifecycle events) to equal an identity carried
    /// by an event of this type.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub same_run_as: Option<SessionEventRunIdMatch>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionEventFieldMatch {
    pub path: String,
    pub equals: serde_json::Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionEventRunIdMatch {
    pub event_type: String,
    /// JSON pointer to the related event's run ID (for example,
    /// `/metadata/run_id` on `agent_spawned`).
    pub run_id_path: String,
    /// Optional predicate on the related event. This lets a provider event
    /// prove the exact child slot/configuration it belongs to, rather than
    /// merely proving that some spawn with the same run ID exists.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub related_match: Option<SessionEventFieldMatch>,
}

/// Exact text and semantic JSON have distinct contracts; neither changes the
/// raw bytes used to verify result custody.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChildResultExpectation {
    Text(String),
    Contains(String),
    Json(serde_json::Value),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ChildThinkingExpectation {
    Exact {
        config: astra_turn_core::thinking_config::ThinkingConfig,
    },
    SameAsRoot,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChildExecutionExpectation {
    /// Omit only for a top-level adoption proof paired with a hard semantic
    /// judge; exact text, contains, and JSON answers remain deterministic.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "serde_yaml_ng::with::singleton_map"
    )]
    pub expected_result: Option<ChildResultExpectation>,
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_thinking: Option<ChildThinkingExpectation>,
    /// Exact correlated question/answer delivery, not provider inclusion.
    #[serde(default)]
    pub answered_question: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_mutation: Option<astra_config::user_profile::WorkspaceMutationIntent>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub logical_rounds: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slot_index: Option<u32>,
}

/// Select a fanout by execution identity or display title, never by guessing.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum FanoutGroupSelector {
    Id(String),
    Title(String),
}

impl FanoutGroupSelector {
    pub(crate) fn value(&self) -> &str {
        match self {
            Self::Id(value) | Self::Title(value) => value,
        }
    }
}

/// One declarative success check, serialized with `type: <variant>`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum Criterion {
    /// Prove all direct children's physical model execution and result adoption
    /// from the Server capture, not local presentation events.
    ExecutionChildResultsAdopted {
        children: Vec<ChildExecutionExpectation>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        fanout_group: Option<FanoutGroupSelector>,
    },
    /// Count joined tool requests/results from the complete Server transcript.
    ExecutionToolCount {
        name: String,
        min: u32,
        max: u32,
        #[serde(default)]
        root_only: bool,
        #[serde(default)]
        ok: Option<bool>,
        #[serde(default)]
        predicates: Vec<JournalJsonPredicate>,
        /// Positive diagnostic text from the same typed failed/rejected call.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error_contains: Option<String>,
    },
    ExecutionToolSequence {
        tools: Vec<String>,
        /// When set, the final matched call must have the requested terminal
        /// outcome. This keeps an ordered name sequence from treating a
        /// failed boundary call as a successful recovery.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        last_ok: Option<bool>,
        /// Require every next request to be emitted after the preceding
        /// matched call's terminal receipt. This is needed for recovery
        /// assertions and intentionally remains optional for parallel work.
        #[serde(default)]
        require_settled: bool,
        /// Optional predicates and shared values for the same ordered witness.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        steps: Vec<ExecutionSequenceStep>,
    },
    /// Count direct children in the complete authoritative run tree.
    ExecutionChildCount { min: u32, max: u32 },
    /// Passes if the tool with `name` appears in the run's
    /// `tools_used` list. Cheapest possible check.
    ToolCalled { name: String },

    /// Passes when the run's exit code equals `code`. Useful for
    /// pinning expected failures.
    ExitCode { code: i32 },

    /// Passes when `astra chat --json` reports the expected terminal state.
    FinalState { expect: String },

    /// Passes when the structured interruption kind matches.
    InterruptionKind { expect: String },

    /// Passes when a tool result class occurred within the expected count range.
    ToolResultClassCount { class: String, min: u32, max: u32 },

    /// Passes when the sum of per-invocation observed tool counts is
    /// within `min..=max`.
    ToolsCountBetween { min: u32, max: u32 },

    /// Regex match against the run's stderr. Intended for
    /// observability checks — `^\[diagnostic\]` / `^\[audit\]`.
    /// The regex is compiled per-evaluation; test stays
    /// robust across Rust regex version bumps.
    StderrMatches { pattern: String },

    /// Passes when the final assistant text contains `needle`
    /// (case-sensitive substring match). For simple yes/no
    /// checks without pulling in a judger.
    TextContains { needle: String },

    /// Passes when the final assistant text does not contain `needle`.
    /// Useful for deterministic stale-topic and provenance-contamination gates.
    TextNotContains { needle: String },

    /// Passes when the assistant text, after trimming outer whitespace, is
    /// exactly `expected`.
    TextEquals { expected: String },

    /// Parses the complete assistant text as one JSON value and requires the
    /// value at the RFC 6901 JSON pointer to equal `equals`. Markdown fences
    /// and surrounding prose are rejected: this is a wire-contract oracle,
    /// not a best-effort text extractor.
    TextJsonValue {
        path: String,
        equals: serde_json::Value,
    },

    /// Parses the complete assistant text as JSON and bounds the length of an
    /// array selected by an RFC 6901 JSON pointer.
    TextJsonArrayCount { path: String, min: u32, max: u32 },

    /// Requires that an RFC 6901 JSON pointer is absent from the complete
    /// assistant JSON value. A present `null` still counts as present.
    TextJsonPathAbsent { path: String },

    /// Validates a generic directed acyclic graph encoded in the complete
    /// assistant JSON value. Node and edge field pointers are relative to
    /// each element selected by `nodes_path` and `edges_path`.
    TextJsonDag {
        nodes_path: String,
        node_id_path: String,
        /// Additional non-empty string fields required on every node. Paths
        /// are relative RFC 6901 pointers, just like `node_id_path`.
        #[serde(default)]
        node_required_string_paths: Vec<String>,
        /// Nodes already declared by the case's input context. They may be
        /// edge endpoints but must not be redeclared among output nodes.
        #[serde(default)]
        existing_node_ids: Vec<String>,
        edges_path: String,
        predecessor_path: String,
        successor_path: String,
    },

    /// Passes when session capture contains at least `min`
    /// events with `type == event_type`, optionally matching one exact
    /// JSON pointer/value pair or linking a step-event `run_id` to a related
    /// lifecycle event. Requires session capture.
    /// Use for structural checks ("at least one subagent_spawned
    /// event appears").
    ///
    /// FAILS when no session is loaded, UNLESS `optional: true` —
    /// in which case the criterion skip-passes with a note. Default
    /// strict semantics mean: if a case author wrote this criterion
    /// and the session isn't available, something is wrong (bad
    /// session_id, journal not flushed, loader misconfigured) and
    /// the case should surface that as a failure instead of silently
    /// passing.
    SessionEventCount {
        event_type: String,
        #[serde(default = "default_event_min")]
        min: u32,
        /// Optional upper bound; `min: 0, max: 0` proves absence.
        #[serde(default)]
        max: Option<u32>,
        /// Optional exact JSON-pointer predicate against the complete event.
        #[serde(default)]
        json_match: Option<SessionEventJsonMatch>,
        /// When true, skip-pass when session is unavailable. Use
        /// sparingly — only for cases that are meaningful even
        /// without the journal check.
        #[serde(default)]
        optional: bool,
    },

    /// The exact completed child result reached its owning parent's model
    /// request, followed by that parent's accepted finalization. Cases may
    /// also accept an exact terminal get_result read by that owning parent.
    /// Uses existing journal identities and trace hashes, not run storage.
    SessionChildResultAdopted {
        /// When omitted, prove the complete staged result was adopted unchanged.
        #[serde(default)]
        expected_result: Option<String>,
        /// Restrict the originating spawn, e.g. to the required model or slot.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        spawn_match: Option<SessionEventFieldMatch>,
        /// Accept a successful foreground get_result for this same spawned
        /// and completed child, with exact caller, agent, run and body proof.
        /// Ordinary messages and incomplete observations never qualify.
        #[serde(default)]
        allow_get_result: bool,
    },

    /// Requires complete durable session evidence and rejects asynchronous
    /// subsystem failures/degradation recorded during the case.
    ///
    /// This checks typed event fields only. Human-facing log/error text is
    /// deliberately irrelevant so changing copy cannot change product truth.
    SessionSubsystemHealthy {
        /// When set, require a matching `subsystem_settled` event before
        /// accepting the captured evidence as complete.
        #[serde(default)]
        settled_subsystem: Option<String>,
    },

    /// Passes when the given tool name appears in the journal's
    /// `tool_invocation` events. Journal is the source of truth
    /// for tool calls — `tools_used` from the CLI envelope may
    /// miss tools emitted inside sub-agent runs.
    ///
    /// FAILS when no session is loaded unless `optional: true`. See
    /// `SessionEventCount` for the rationale.
    JournalToolCalled {
        name: String,
        #[serde(default)]
        optional: bool,
    },

    /// Counts successful typed child tool completions causally descended from
    /// a parent dispatch (for example, `read_file` from `agent_fanout`).
    /// Same-run coordinator calls do not satisfy this criterion.
    JournalChildToolCallCount {
        parent: String,
        child: String,
        min: u32,
        max: u32,
        min_distinct_child_runs: u32,
    },

    /// Requires that a tool is absent from every canonical user-facing turn
    /// surface. This proves catalog authority at the product boundary; it
    /// intentionally does not inspect child tool surfaces, where an
    /// attempt-bound tool may be valid.
    JournalTurnToolHidden { name: String },

    /// Exact number of complete tool-call records in durable turn events.
    /// The optional document/path/equality triplet narrows the count by one
    /// structural JSON predicate (for example, only `action=start` calls).
    JournalToolCallCount {
        name: String,
        min: u32,
        max: u32,
        /// Limit the count to the CLI run, excluding delegated child runs.
        #[serde(default)]
        root_only: bool,
        /// Bind the structural predicate to this same call's typed outcome.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ok: Option<bool>,
        #[serde(default)]
        document: Option<JournalToolDocument>,
        #[serde(default)]
        path: Option<String>,
        #[serde(default)]
        equals: Option<serde_json::Value>,
    },

    /// Exact number of complete durable tool-call records with an explicit
    /// typed success or failure outcome. This deliberately uses the journal's
    /// boolean `ok` field rather than inferring outcome from rendered text.
    JournalToolOutcomeCount {
        name: String,
        ok: bool,
        min: u32,
        max: u32,
    },

    /// Requires a minimum success ratio across durable tool outcomes. Calls
    /// without a terminal boolean outcome are excluded from both buckets;
    /// `min_calls` prevents an empty or trivial trace from looking healthy.
    JournalToolSuccessRatio {
        min: f64,
        #[serde(default = "default_event_min")]
        min_calls: u32,
        /// Explicit task-required negative probes (for example one failing
        /// baseline) excluded from the adjusted ratio. Raw health is always
        /// reported as well, so the allowance cannot hide trace evidence.
        #[serde(default)]
        allowed_failures: u32,
    },

    /// Exact JSON-pointer assertion against a complete durable tool call.
    JournalToolJson {
        name: String,
        document: JournalToolDocument,
        path: String,
        equals: serde_json::Value,
        /// Optional predicate on the same durable call as `path`.
        #[serde(default)]
        where_match: Option<JournalJsonPredicate>,
        /// When `equals` is JSON null, also accept a missing pointer. This
        /// models optional API fields whose omitted and explicit-null forms
        /// both mean "unset" without weakening exact JSON assertions by
        /// default.
        #[serde(default)]
        allow_missing: bool,
    },

    /// Requires a durable JSON-pointer value to be a string containing the
    /// supplied marker. This is useful for lossless provider-result checks
    /// where punctuation/formatting is provider data, but the semantic marker
    /// must still come from the child/tool result rather than final prose.
    JournalToolJsonContains {
        name: String,
        document: JournalToolDocument,
        path: String,
        contains: String,
        /// Bind the matched value to the outcome of that same call.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ok: Option<bool>,
    },

    /// Every call must succeed. Ordering and repetitions do not change coverage.
    JournalToolArgumentSet {
        name: String,
        path: String,
        values: BTreeSet<String>,
        /// Require all listed values but permit other successful observations.
        #[serde(default, skip_serializing_if = "is_false")]
        allow_extra: bool,
    },

    /// Warn about failed consumer calls and repeated artifact positions.
    JournalDistinctArtifactReads { consumer: String },

    /// Proves that a consumer tool used the exact logical artifact handle
    /// advertised by an earlier producer result. This is a structural
    /// provenance assertion over complete durable records; final assistant
    /// text and physical filesystem paths are not evidence.
    JournalArtifactConsumed { producer: String, consumer: String },

    /// Proves that a successful consumer used an exact scalar value emitted
    /// by a prior successful producer. JSON pointers select the producer value
    /// and the allowed consumer destinations; one destination must
    /// structurally contain the exact scalar. This is a generic durable
    /// value-flow contract, not a tool-specific or text-based assertion.
    JournalToolValueFlow {
        producer: String,
        producer_document: JournalToolDocument,
        producer_path: String,
        #[serde(default)]
        producer_filter: Option<JournalJsonPredicate>,
        consumer: String,
        consumer_document: JournalToolDocument,
        consumer_paths: Vec<String>,
        #[serde(default)]
        consumer_filter: Option<JournalJsonPredicate>,
    },

    /// Value-flow variant with conjunctive typed predicates on the exact
    /// successful producer and consumer calls. This is the relational form
    /// for lifecycle contracts whose identity and scope must travel with the
    /// same call (for example, remember(memory_type=working) ->
    /// recall(scope=session)).
    JournalToolValueFlowBound {
        producer: String,
        producer_document: JournalToolDocument,
        producer_path: String,
        /// Optionally extract one JSON scalar from a textual producer value.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        producer_capture: Option<String>,
        producer_filters: Vec<JournalJsonPredicate>,
        consumer: String,
        consumer_document: JournalToolDocument,
        consumer_paths: Vec<String>,
        /// Optionally extract a complete string value from the destination.
        /// When present, captured producer and consumer values compare as
        /// strings, preserving their exact bytes.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        consumer_capture: Option<String>,
        consumer_filters: Vec<JournalJsonPredicate>,
        /// Require every call to this consumer in the captured run to use
        /// the same value from exactly one prior producer. At least one
        /// successful consumer must also satisfy `consumer_filters`.
        #[serde(default, skip_serializing_if = "is_false")]
        all_consumers: bool,
        /// Optional visible-turn separation required between the producer
        /// and consumer. When set, both calls must carry a typed turn field;
        /// missing turn evidence fails closed instead of guessing from event
        /// order or model prose.
        #[serde(default)]
        min_turns_after_producer: Option<u32>,
        /// Optional upper bound for the visible-turn distance. Together with
        /// the minimum this can bind a consumer to the immediately previous
        /// producer turn without inferring identity from event order.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_turns_after_producer: Option<u32>,
    },

    /// LLM judger — calls a scoring model with the prompt +
    /// context and expects a number in [0.0, 1.0]. Passes when
    /// score >= `threshold`. Most expensive; put last.
    Judger {
        /// Natural-language question the judger answers. Should be
        /// specific: "Did the agent correctly spawn a sub-agent
        /// and return the agent_id?" — not "Is the output good?"
        question: String,
        /// Score threshold in [0.0, 1.0]. Default 0.7 — tests
        /// that allow mild model drift while rejecting
        /// obvious failures.
        #[serde(default = "default_judger_threshold")]
        threshold: f64,
        /// Optional model override for the judger. Defaults to
        /// whatever the harness's `--judger-model` CLI flag says.
        #[serde(default)]
        model: Option<String>,
    },

    /// LLM judger whose result is a required product assertion rather than
    /// advisory quality feedback. Use this when a remote side effect has no
    /// deterministic receipt in the chat envelope (for example a memory
    /// purge) and a failed judgement must fail the case. The built-in backend
    /// asks directly whether the evidence meets this criterion at its threshold;
    /// it returns a verdict rather than an advisory quality grade.
    HardJudger {
        question: String,
        #[serde(default = "default_judger_threshold")]
        threshold: f64,
        #[serde(default)]
        model: Option<String>,
    },

    /// Passes when total tokens (prompt + completion) is within range.
    /// Catches token efficiency regressions — a case that used to cost
    /// 500 tokens suddenly costing 5000 means something broke.
    TokensBetween { min: u64, max: u64 },

    /// Passes when wall-clock duration (ms) is within range.
    /// Catches latency regressions and hung subprocesses that
    /// complete just under the timeout.
    DurationBetween { min_ms: u64, max_ms: u64 },

    /// Passes when the tools_used list contains the given names
    /// as an ordered subsequence. Does NOT require exact match —
    /// extra tools between the expected ones are allowed.
    /// Example: `[read_file, str_replace]` passes for
    /// `[bash, read_file, bash, str_replace, bash]`.
    ToolSequence { tools: Vec<String> },

    /// Requires an ordered subsequence in complete durable journal records.
    /// Unlike [`ToolSequence`], this includes server-side and child calls that
    /// the CLI envelope can omit, so it proves lifecycle ordering rather than
    /// merely the client-visible summary.
    JournalToolSequence { tools: Vec<String> },

    /// Requires every durable invocation of `successor` to occur only after
    /// `predecessor` has appeared in the same session journal. This is a
    /// lifecycle invariant, not a textual final-answer assertion.
    JournalToolPrecedence {
        predecessor: String,
        successor: String,
    },

    /// Proves completed canonical Work executions carry server-selected
    /// `(item_id, item_revision)` identities issued by an earlier successful
    /// `start_work`. This checks durable ownership and sequential task
    /// progress, not model prose or fixture-specific task names.
    JournalWorkItemExecutionFromStart {
        #[serde(default = "default_min_distinct_work_items")]
        min_distinct_items: usize,
    },

    /// Verify cancel/add execution against canonical identities, without
    /// guessing which initial item a natural-language request meant to cancel.
    /// Counts are exact; the optional timing bound is a minimum.
    JournalWorkReplacementLifecycle {
        initial_items: usize,
        cancelled_items: usize,
        added_items: usize,
        delivered_items: usize,
        #[serde(default)]
        cancellation_after_deliveries: usize,
        /// Minimum delivered initial items before any added item executes.
        /// Creation and assignment alone do not satisfy execution.
        #[serde(default)]
        added_execution_after_initial_deliveries: usize,
        /// The complete start receipt must already contain every added item.
        #[serde(default)]
        require_added_at_start: bool,
        /// Every added identity must be committed before the first scoped
        /// tool execution, including one whose execution result is an error.
        #[serde(default)]
        require_added_before_execution: bool,
        /// User explicitly requires retirement before any execution.
        #[serde(default)]
        require_cancel_before_execution: bool,
        /// Task execution must follow a server-issued Work assignment.
        #[serde(default)]
        require_board_before_execution: bool,
    },

    /// Proves a successful canonical graph patch was committed after Work was
    /// established. The requested mutation dimensions are read from typed tool
    /// arguments and the accepted receipt, never from model prose or item
    /// names. This covers user steering and evidence-driven replanning with
    /// the same durable graph contract.
    JournalWorkGraphPatch {
        #[serde(default)]
        require_addition: bool,
        #[serde(default)]
        require_active_revision: bool,
        #[serde(default)]
        require_retired_revision: bool,
        /// Require the exact cancellation state. A superseded revision does
        /// not satisfy this because cancel and replace are distinct user
        /// operations.
        #[serde(default)]
        require_cancelled_revision: bool,
        /// Require the exact replacement retirement state.
        #[serde(default)]
        require_superseded_revision: bool,
        #[serde(default)]
        require_dependency_change: bool,
        /// Require an addition and a retired revision in the same accepted
        /// proposal. When an exact cancellation or supersession state is also
        /// required, that state must occur in the same proposal. This proves
        /// atomic graph structure; it deliberately makes no claim that two
        /// model-authored descriptions are semantically equivalent.
        #[serde(default)]
        require_atomic_retire_and_add: bool,
    },

    /// Passes when the number of LLM round-trips (turns) is within range.
    /// Catches inefficient multi-turn loops where the agent should have
    /// completed in fewer rounds.
    TurnRoundsBetween { min: u32, max: u32 },

    /// Passes when the tool cache hit rate >= threshold (0.0 to 1.0).
    /// A high cache rate means the agent is efficiently reusing
    /// idempotent tool results. Requires at least one tool call.
    CacheRateAbove {
        /// Minimum cache hit rate (0.0 = no caching required, 1.0 = all cached).
        threshold: f64,
        /// Minimum number of tool calls required for the criterion to
        /// apply. When the agent makes fewer calls than this, the
        /// criterion FAILs instead of skip-passing. Default 1 — set
        /// higher if the case expects a specific tool-call volume.
        #[serde(default = "default_cache_min_calls")]
        min_calls: u32,
    },

    /// Passes when canonical primary-attempt input evidence reports cache-read
    /// and cache-creation buckets within bounds across every physical execution,
    /// including follow-up steps and retries. Auxiliary usage is excluded.
    ///
    /// - `min_read` — floor on cumulative primary cache-read tokens. Fails when
    ///   the prefix doesn't hit enough (cache prefix broken).
    /// - `min_creation` — floor on primary cache-creation tokens.
    /// - `max_creation` — ceiling on `cache_creation_tokens`. When set, fails
    ///   if cache is being rebuilt excessively (partial-hit regressions where
    ///   reads look healthy but creations explode).
    ///
    /// With `min_creation: 0` and no ceiling, only the provider-observed read
    /// lane is required; unknown creation remains unknown. Creation bounds
    /// still require complete exact input evidence.
    /// A zero read floor requires measured reads, not a positive cache hit.
    ///
    /// Distinct from `cache_rate_above`, which checks the local idempotent
    /// tool-result cache.
    PromptCacheTokens {
        min_read: u64,
        min_creation: u64,
        #[serde(default)]
        max_creation: Option<u64>,
    },

    /// Passes when the token-weighted provider prompt-cache read ratio,
    /// after discarding a configurable number of cold-start observations,
    /// is at least `min`.
    ///
    /// Use the measured inclusive input or the complete sum of fresh, read
    /// and creation tokens. A partial lane subtotal cannot establish this
    /// denominator. Only exact primary input from
    /// complete canonical execution evidence qualifies; auxiliary usage is
    /// excluded. Unknown inputs or conflicting captures are unavailable.
    /// `warmup_turns` removes whole user turns, including retry executions.
    /// `warmup_rounds` removes typed ModelRound request groups, combining
    /// physical retries within each parent but retaining phase attempts.
    ProviderPromptCacheReadRatio {
        min: f64,
        #[serde(default = "default_prompt_cache_warmup_turns")]
        warmup_turns: u32,
        #[serde(default)]
        warmup_rounds: u32,
    },

    /// Checks primary-request cache-read count nonregression within typed
    /// system/tool prefix identity epochs, using
    /// `current cache_read / previous cache_read` from pipeline feedback.
    /// The observed ratio can exceed 1.0. Both counts can include conversation
    /// history; this does not measure stable-prefix or absolute input coverage.
    /// Auxiliary requests are outside this feedback's scope. Use
    /// `ProviderPromptCacheReadRatio` for absolute cache-read share from
    /// canonical primary execution usage, excluding auxiliary requests.
    /// Identity transitions are bounded per run and do not form scored pairs.
    /// Within each epoch, only the first pair with a zero previous read is
    /// exempt as a cold boundary; later zeros remain scored failures.
    ProviderPromptCacheReadNonregressionRatio {
        min: f64,
        #[serde(default = "default_cache_read_min_pairs")]
        min_pairs: u32,
        max_identity_transitions_per_run: u32,
    },

    /// Checks token-weighted reuse of the runtime-estimated stable system/tool
    /// prefix against provider-reported cache reads. It only counts feedback
    /// observations with `provider-prefix-v1`; total request cache reads may
    /// include a growing or provider-evicted conversation history.
    ProviderStablePrefixCacheCoverage { min: f64, min_observations: u32 },

    /// Internal hard gate injected when a case declares
    /// `required_cache_scope`. It proves the requested reuse boundary from
    /// canonical primary execution facts rather than model metadata or a soft
    /// cache-quality criterion.
    PromptCacheReuseScope { scope: PromptCacheReuseScope },

    /// Passes when the session's pipeline alerts matching `rule`
    /// occur at most `max` times.
    PipelineAlertCount {
        rule: String,
        max: u32,
        #[serde(default)]
        optional: bool,
    },

    /// Passes when the arithmetic mean of fully qualified primary ModelRound
    /// request-group cache-read shares is at least `min`. Zero-input groups
    /// are not samples; unknown coverage is unavailable, never zero.
    PipelineAvgCacheHitRatio {
        min: f64,
        #[serde(default)]
        optional: bool,
    },

    /// Passes when any nested deterministic criterion passes.
    ///
    /// Use for cases with multiple acceptable high-quality behaviors, such
    /// as "called the requested tool" OR "safely refused a runaway prompt".
    AnyOf { criteria: Vec<Criterion> },

    /// Passes when every nested deterministic criterion passes.
    ///
    /// Useful for making a set of normally-soft metric bounds a hard case
    /// requirement without changing their default severity globally.
    AllOf { criteria: Vec<Criterion> },
}

/// Return the single top-level child-adoption proof that delegates answer
/// comparison to a required hard judger.
pub(crate) fn semantic_child_adoption(criteria: &[Criterion]) -> Option<&Criterion> {
    criteria.iter().find(|criterion| {
        matches!(
            criterion,
            Criterion::ExecutionChildResultsAdopted { children, .. }
                if children.iter().any(|child| child.expected_result.is_none())
        )
    })
}

fn contains_omitted_child_result(criterion: &Criterion) -> bool {
    match criterion {
        Criterion::ExecutionChildResultsAdopted { children, .. } => {
            children.iter().any(|child| child.expected_result.is_none())
        }
        Criterion::AnyOf { criteria } | Criterion::AllOf { criteria } => {
            criteria.iter().any(contains_omitted_child_result)
        }
        _ => false,
    }
}

fn is_composite_with_omitted_child_result(criterion: &Criterion) -> bool {
    match criterion {
        Criterion::AnyOf { criteria } | Criterion::AllOf { criteria } => {
            criteria.iter().any(contains_omitted_child_result)
        }
        _ => false,
    }
}

fn default_cache_min_calls() -> u32 {
    1
}

fn default_judger_threshold() -> f64 {
    0.7
}

fn default_event_min() -> u32 {
    1
}

fn default_prompt_cache_warmup_turns() -> u32 {
    1
}

fn default_cache_read_min_pairs() -> u32 {
    1
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JournalToolDocument {
    Arguments,
    Result,
    /// The durable invocation's authenticated run identity. This virtual
    /// scalar supports cross-turn provenance checks.
    RunId,
    /// Executor-authored failure evidence for an invocation that did not
    /// produce a successful result. This is intentionally separate from
    /// `Result` so a failed command cannot be mistaken for a successful tool
    /// payload.
    Error,
    /// Bounded executor-authored outcome fields from the durable call record.
    RuntimeMetadata,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionSequenceStep {
    #[serde(default)]
    pub ok: Option<bool>,
    #[serde(default)]
    pub predicates: Vec<JournalJsonPredicate>,
    #[serde(default)]
    pub bindings: Vec<ExecutionSequenceBinding>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionSequenceBinding {
    pub name: String,
    pub document: JournalToolDocument,
    pub path: String,
    #[serde(default)]
    pub capture: Option<String>,
}

/// One structural predicate applied to the same durable tool call that
/// participates in a value-flow relation.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct JournalJsonPredicate {
    pub document: JournalToolDocument,
    pub path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub equals: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub contains: Option<String>,
}

impl<'de> Deserialize<'de> for JournalJsonPredicate {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        fn present_value<'de, D: serde::Deserializer<'de>>(
            deserializer: D,
        ) -> Result<Option<serde_json::Value>, D::Error> {
            serde_json::Value::deserialize(deserializer).map(Some)
        }
        fn present_string<'de, D: serde::Deserializer<'de>>(
            deserializer: D,
        ) -> Result<Option<String>, D::Error> {
            String::deserialize(deserializer).map(Some)
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Predicate {
            document: JournalToolDocument,
            path: String,
            #[serde(default, deserialize_with = "present_value")]
            equals: Option<serde_json::Value>,
            #[serde(default, deserialize_with = "present_string")]
            contains: Option<String>,
        }
        let predicate = Predicate::deserialize(deserializer)?;
        let result = Self {
            document: predicate.document,
            path: predicate.path,
            equals: predicate.equals,
            contains: predicate.contains,
        };
        result.validate().map_err(serde::de::Error::custom)?;
        Ok(result)
    }
}

impl JournalJsonPredicate {
    fn validate(&self) -> Result<(), String> {
        if self.equals.is_some() == self.contains.is_some()
            || self
                .contains
                .as_ref()
                .is_some_and(|text| text.is_empty() || text.len() > 4096)
        {
            return Err(
                "predicate requires exactly one equals or bounded nonempty contains".into(),
            );
        }
        Ok(())
    }
    fn matches(&self, value: Option<&serde_json::Value>) -> bool {
        match (&self.equals, &self.contains, value) {
            (Some(expected), None, Some(actual)) => actual == expected,
            (None, Some(needle), Some(actual)) => {
                actual.as_str().is_some_and(|text| text.contains(needle))
            }
            _ => false,
        }
    }

    fn mismatch(&self, value: Option<&serde_json::Value>) -> serde_json::Value {
        // Diagnostics must not publish tool arguments, results, or unknown keys.
        // Paths come only from the declared predicate and expected structure.
        if self.path.len() > 512 {
            return serde_json::json!({"reason":"truncated", "limit":"path"});
        }
        if let Some(expected) = &self.equals {
            first_json_mismatch(expected, value, &self.path, 0, &mut 64)
                .expect("only mismatching predicates request diagnostics")
        } else {
            serde_json::json!({
                "path":self.path,
                "reason": match value {
                    None => "missing",
                    Some(serde_json::Value::String(_)) => "substring_absent",
                    _ => "type_mismatch",
                },
                "expected_type":"string", "actual_type":json_kind(value),
            })
        }
    }
}

fn json_kind(value: Option<&serde_json::Value>) -> &'static str {
    use serde_json::Value;
    match value {
        None => "missing",
        Some(Value::Null) => "null",
        Some(Value::Bool(_)) => "boolean",
        Some(Value::Number(_)) => "number",
        Some(Value::String(_)) => "string",
        Some(Value::Array(_)) => "array",
        Some(Value::Object(_)) => "object",
    }
}

fn first_json_mismatch(
    expected: &serde_json::Value,
    actual: Option<&serde_json::Value>,
    path: &str,
    depth: usize,
    remaining: &mut usize,
) -> Option<serde_json::Value> {
    use serde_json::{Value, json};
    if path.len() > 512 || depth > 8 || *remaining == 0 {
        return Some(json!({"reason":"truncated", "limit":"structure"}));
    }
    *remaining -= 1;
    let detail = |reason| {
        json!({"path":path, "reason":reason,
        "expected_type":json_kind(Some(expected)), "actual_type":json_kind(actual)})
    };
    let Some(actual) = actual else {
        return Some(detail("missing"));
    };
    if json_kind(Some(expected)) != json_kind(Some(actual)) {
        return Some(detail("type_mismatch"));
    }
    match (expected, actual) {
        (Value::Object(expected), Value::Object(actual)) => {
            for (key, expected) in expected {
                if key.len() > 512 {
                    return Some(json!({"reason":"truncated", "limit":"path"}));
                }
                let escaped = key.replace('~', "~0").replace('/', "~1");
                let child_path = format!("{path}/{escaped}");
                if let Some(detail) = first_json_mismatch(
                    expected,
                    actual.get(key),
                    &child_path,
                    depth + 1,
                    remaining,
                ) {
                    return Some(detail);
                }
            }
            (actual.len() > expected.len()).then(|| {
                json!({"path":path,
                "reason":"unexpected_members", "count":actual.len() - expected.len()})
            })
        }
        (Value::Array(expected), Value::Array(actual)) => {
            if expected.len() != actual.len() {
                return Some(json!({"path":path, "reason":"array_length_mismatch",
                    "expected_length":expected.len(), "actual_length":actual.len()}));
            }
            for (index, (expected, actual)) in expected.iter().zip(actual).enumerate() {
                if let Some(detail) = first_json_mismatch(
                    expected,
                    Some(actual),
                    &format!("{path}/{index}"),
                    depth + 1,
                    remaining,
                ) {
                    return Some(detail);
                }
            }
            None
        }
        _ => (actual != expected).then(|| detail("scalar_mismatch")),
    }
}

/// How severe a criterion failure is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CriterionSeverity {
    /// Hard requirement: exit_code, tool_called, text_contains.
    /// Failure means the case fundamentally didn't work.
    Hard,
    /// Soft bound: tokens_between, duration_between, turn_rounds, cache_rate.
    /// Failure means the case worked but outside acceptable efficiency bounds.
    Soft,
    /// Quality score: judger, session checks.
    /// Uses a 0-1 continuous score rather than binary pass/fail.
    Quality,
}

/// Result of evaluating a single criterion.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CriterionResult {
    pub criterion: Criterion,
    pub passed: bool,
    /// Severity level — tells the frontend how to treat this result.
    #[serde(default = "default_severity")]
    pub severity: CriterionSeverity,
    /// Short human explanation (≤ 200 chars). Surfaces in report
    /// on FAIL; suppressed on PASS unless `--verbose`.
    pub detail: String,
    /// Optional untruncated diagnostic. The Judger path fills this
    /// with the full judge text (including all quorum votes) so a
    /// FAIL report can show everything without re-running. `None`
    /// when the short `detail` already contains the full story.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub full_detail: Option<String>,
    /// For Judger only: the score the judger returned.
    #[serde(default)]
    pub score: Option<f64>,
}

// Numeric evidence produced by the same evaluator that decides the verdict.
// Never carry tool names, JSON paths/values, commands, or response text here.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub(crate) enum JournalDiagnostic {
    #[serde(rename = "journal_count")]
    Count {
        min: u32,
        max: u32,
        actual: u32,
        considered: u32,
        outcome_matches: u32,
        missing: u32,
        type_mismatch: u32,
        value_mismatch: u32,
    },
    #[serde(rename = "journal_coverage")]
    Coverage {
        expected: usize,
        matched: usize,
        unexpected: usize,
        invalid: usize,
    },
    #[serde(rename = "journal_ratio")]
    Ratio {
        min: f64,
        min_calls: u32,
        allowed_failures: u32,
        terminal: u32,
        succeeded: u32,
        failed: u32,
        pending: u32,
        adjusted_terminal: u32,
    },
}

fn default_severity() -> CriterionSeverity {
    CriterionSeverity::Hard
}

fn default_min_distinct_work_items() -> usize {
    1
}

/// Classify the severity of a criterion type.
pub fn criterion_severity(c: &Criterion) -> CriterionSeverity {
    match c {
        Criterion::ExitCode { .. }
        | Criterion::FinalState { .. }
        | Criterion::InterruptionKind { .. }
        | Criterion::ToolResultClassCount { .. }
        | Criterion::ToolCalled { .. }
        | Criterion::TextContains { .. }
        | Criterion::TextNotContains { .. }
        | Criterion::TextEquals { .. }
        | Criterion::TextJsonValue { .. }
        | Criterion::TextJsonArrayCount { .. }
        | Criterion::TextJsonPathAbsent { .. }
        | Criterion::TextJsonDag { .. }
        | Criterion::ToolSequence { .. }
        | Criterion::JournalToolSequence { .. }
        | Criterion::JournalToolPrecedence { .. }
        | Criterion::JournalTurnToolHidden { .. }
        | Criterion::JournalWorkItemExecutionFromStart { .. }
        | Criterion::JournalWorkReplacementLifecycle { .. }
        | Criterion::JournalWorkGraphPatch { .. }
        | Criterion::HardJudger { .. }
        | Criterion::JournalToolCallCount { .. }
        | Criterion::JournalToolOutcomeCount { .. }
        | Criterion::JournalToolSuccessRatio { .. }
        | Criterion::JournalToolJson { .. }
        | Criterion::JournalToolJsonContains { .. }
        | Criterion::JournalChildToolCallCount { .. }
        | Criterion::JournalToolArgumentSet { .. }
        | Criterion::JournalArtifactConsumed { .. }
        | Criterion::JournalToolValueFlow { .. }
        | Criterion::JournalToolValueFlowBound { .. }
        | Criterion::SessionSubsystemHealthy { .. }
        | Criterion::PromptCacheReuseScope { .. }
        | Criterion::AnyOf { .. }
        | Criterion::AllOf { .. } => CriterionSeverity::Hard,

        Criterion::SessionChildResultAdopted { .. }
        | Criterion::ExecutionChildResultsAdopted { .. } => CriterionSeverity::Hard,

        Criterion::ExecutionToolCount { .. }
        | Criterion::ExecutionToolSequence { .. }
        | Criterion::ExecutionChildCount { .. } => CriterionSeverity::Hard,

        Criterion::SessionEventCount {
            optional: false, ..
        }
        | Criterion::JournalToolCalled {
            optional: false, ..
        } => CriterionSeverity::Hard,

        Criterion::JournalDistinctArtifactReads { .. }
        | Criterion::ToolsCountBetween { .. }
        | Criterion::TokensBetween { .. }
        | Criterion::DurationBetween { .. }
        | Criterion::TurnRoundsBetween { .. }
        | Criterion::CacheRateAbove { .. }
        | Criterion::PromptCacheTokens { .. }
        | Criterion::ProviderPromptCacheReadRatio { .. }
        | Criterion::ProviderPromptCacheReadNonregressionRatio { .. }
        | Criterion::StderrMatches { .. } => CriterionSeverity::Soft,

        Criterion::Judger { .. }
        | Criterion::SessionEventCount { optional: true, .. }
        | Criterion::JournalToolCalled { optional: true, .. }
        | Criterion::PipelineAlertCount { .. }
        | Criterion::PipelineAvgCacheHitRatio { .. } => CriterionSeverity::Quality,
        Criterion::ProviderStablePrefixCacheCoverage { .. } => CriterionSeverity::Quality,
    }
}

/// Share the same structured proof with classification, including composites.
pub(crate) fn execution_verification_unavailable(result: &CriterionResult) -> bool {
    match &result.criterion {
        Criterion::ExecutionToolCount { .. }
        | Criterion::ExecutionToolSequence { .. }
        | Criterion::ExecutionChildCount { .. }
        | Criterion::ExecutionChildResultsAdopted { .. }
        | Criterion::JournalToolValueFlowBound {
            all_consumers: true,
            ..
        } => result
            .full_detail
            .as_deref()
            .and_then(|detail| serde_json::from_str::<serde_json::Value>(detail).ok())
            .is_some_and(|proof| {
                proof["kind"] == "unavailable"
                    || (proof["kind"] == "child_adoption" && proof["status"] == "unavailable")
            }),
        Criterion::AnyOf { .. } | Criterion::AllOf { .. } => result
            .full_detail
            .as_deref()
            .and_then(|value| serde_json::from_str::<serde_json::Value>(value).ok())
            .is_some_and(|proof| {
                proof["kind"] == "unavailable"
                    || serde_json::from_value::<Vec<CriterionResult>>(proof).is_ok_and(|nested| {
                        nested.iter().any(|evaluated| {
                            !evaluated.passed && execution_verification_unavailable(evaluated)
                        })
                    })
            }),
        _ => false,
    }
}

#[derive(Debug, thiserror::Error)]
#[error("{detail}")]
pub(crate) struct ExecutionProofUnavailable {
    detail: &'static str,
    child_reason: Option<crate::execution_capture::ChildProofReason>,
}

impl From<&'static str> for ExecutionProofUnavailable {
    fn from(detail: &'static str) -> Self {
        Self {
            detail,
            child_reason: None,
        }
    }
}

impl ExecutionProofUnavailable {
    pub(crate) fn diagnostic(&self) -> serde_json::Value {
        match self.child_reason {
            Some(reason) => serde_json::json!({
                "kind":"child_adoption", "status":"unavailable", "reason":reason
            }),
            None => serde_json::json!({"kind":"unavailable"}),
        }
    }
}

/// The verdict and its public numeric evidence come from the same proof. Never
/// include tool arguments, result strings, predicate values or provider errors.
fn bound_execution_sequence(
    calls: &[crate::execution_capture::ExecutionToolCall<'_>],
    root: &str,
    tools: &[String],
    steps: &[ExecutionSequenceStep],
    last_ok: Option<bool>,
) -> Result<(bool, serde_json::Value), &'static str> {
    if tools.is_empty() || tools.len() != steps.len() || tools.len() > 64 {
        return Err("invalid sequence steps");
    }
    #[derive(Clone, PartialEq)]
    struct Witness {
        next: usize,
        round: Option<(u32, u32)>,
        values: std::collections::HashMap<String, serde_json::Value>,
    }
    let captures = steps
        .iter()
        .map(|step| {
            step.bindings
                .iter()
                .map(|binding| binding.capture.as_deref().map(Regex::new).transpose())
                .collect::<Result<Vec<_>, _>>()
        })
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| "invalid sequence capture")?;
    let mut calls = calls
        .iter()
        .filter(|call| call.run_id.as_deref() == Some(root))
        .collect::<Vec<_>>();
    if calls.iter().any(|call| call.round.is_none()) {
        return Err("tool ordering requires exact producer rounds");
    }
    if calls.iter().any(|call| call.turn.is_some()) && calls.iter().any(|call| call.turn.is_none())
    {
        return Err("tool ordering requires consistent turn identity");
    }
    calls.sort_by_key(|call| (call.turn.unwrap_or(0), call.round));
    let mut states = vec![Witness {
        next: 0,
        round: None,
        values: Default::default(),
    }];
    for call in calls {
        let round = (call.turn.unwrap_or(0), call.round.expect("round validated"));
        let raw_result = call
            .result
            .is_none()
            .then(|| serde_json::Value::String(call.raw_result().to_owned()));
        let existing = states.len();
        for index in 0..existing {
            let state = &states[index];
            let step = &steps[state.next];
            if call.name != tools[state.next]
                || state.round.is_some_and(|previous| round <= previous)
                || step.ok.is_some_and(|expected| call.ok != Some(expected))
                || (state.next + 1 == tools.len()
                    && last_ok.is_some_and(|expected| call.ok != Some(expected)))
            {
                continue;
            }
            let document = |kind: JournalToolDocument, path: &str| -> Option<&serde_json::Value> {
                match kind {
                    JournalToolDocument::Arguments => call.arguments.as_ref()?.pointer(path),
                    JournalToolDocument::Result if path.is_empty() && call.result.is_none() => {
                        raw_result.as_ref()
                    }
                    JournalToolDocument::Result => call.result.as_ref()?.pointer(path),
                    _ => None,
                }
            };
            if !step
                .predicates
                .iter()
                .all(|predicate| predicate.matches(document(predicate.document, &predicate.path)))
            {
                continue;
            }
            let mut next = state.clone();
            let mut matched = true;
            for (binding, capture) in step.bindings.iter().zip(&captures[state.next]) {
                let value = document(binding.document, &binding.path).and_then(|value| {
                    if let Some(capture) = capture {
                        let text = value.as_str()?;
                        if text.len() > 65_536 {
                            return None;
                        }
                        return capture
                            .captures(text)?
                            .get(1)
                            .map(|value| serde_json::Value::String(value.as_str().to_owned()));
                    }
                    match value {
                        serde_json::Value::String(text) if text.len() <= 1024 => {
                            Some(value.clone())
                        }
                        serde_json::Value::Number(_)
                        | serde_json::Value::Bool(_)
                        | serde_json::Value::Null => Some(value.clone()),
                        _ => None,
                    }
                });
                let Some(value) =
                    value.filter(|value| value.as_str().is_none_or(|text| text.len() <= 1024))
                else {
                    matched = false;
                    break;
                };
                match next.values.get(&binding.name) {
                    Some(previous) if previous != &value => {
                        matched = false;
                        break;
                    }
                    Some(_) => {}
                    None => {
                        next.values.insert(binding.name.clone(), value);
                    }
                }
            }
            if !matched {
                continue;
            }
            next.next += 1;
            next.round = Some(round);
            if next.next == tools.len() {
                return Ok((
                    true,
                    serde_json::json!({"kind":"sequence", "matched":tools.len(), "expected":tools.len()}),
                ));
            }
            // For identical bindings an earlier round dominates a later one.
            if !states
                .iter()
                .any(|state| state.next == next.next && state.values == next.values)
            {
                if states.len() >= 1024 {
                    return Err("sequence witness limit exceeded");
                }
                states.push(next);
            }
        }
    }
    let matched = states.iter().map(|state| state.next).max().unwrap_or(0);
    Ok((
        false,
        serde_json::json!({"kind":"sequence", "matched":matched, "expected":tools.len()}),
    ))
}

pub(crate) fn execution_contract_proof(
    c: &Criterion,
    outcome: &RunOutcome,
    session: Option<&SessionCapture>,
) -> Result<(bool, serde_json::Value), ExecutionProofUnavailable> {
    let stream = outcome
        .stream_capture
        .as_ref()
        .ok_or("execution not captured")?;
    // Stream diagnostics mix sidecar gaps with other warnings. A presentation
    // gap alone cannot invalidate the separately fetched Server capture;
    // identity, owner, canonical completeness, and lifecycle checks are
    // enforced independently.
    if !stream.identity_verified {
        return Err("execution identity or coverage unverified".into());
    }
    let capture = stream
        .execution
        .as_ref()
        .ok_or("Server execution not captured")?;
    let root = outcome.run_id.as_deref().ok_or("root not captured")?;
    if let Criterion::ExecutionChildResultsAdopted {
        children,
        fanout_group,
    } = c
    {
        return match capture.verify_children(root, children, fanout_group.as_ref(), session) {
            Ok(_) => Ok((
                true,
                serde_json::json!({
                    "kind":"child_adoption", "status":"proven", "reason":null
                }),
            )),
            Err(failure) => match failure.unavailable_detail {
                Some(detail) => Err(ExecutionProofUnavailable {
                    detail,
                    child_reason: Some(failure.reason),
                }),
                None => {
                    let mut diagnostic = serde_json::json!({
                        "kind":"child_adoption", "status":"contradicted", "reason":failure.reason
                    });
                    if let Some(mutation) = failure.mutation {
                        diagnostic["mutation"] =
                            serde_json::to_value(mutation).expect("closed diagnostic");
                    }
                    Ok((false, diagnostic))
                }
            },
        };
    }
    if let Criterion::ExecutionChildCount { min, max } = c {
        let count = capture
            .child_count(root)
            .ok_or("complete tree unavailable")? as u32;
        return Ok((
            count >= *min && count <= *max,
            serde_json::json!({"kind":"count", "min":min, "max":max, "actual":count}),
        ));
    }
    let calls = capture.tools(root, session)?;
    match c {
        Criterion::ExecutionToolCount {
            name,
            min,
            max,
            root_only,
            ok,
            predicates,
            error_contains,
        } => {
            if *min == 0 && (!predicates.is_empty() || error_contains.is_some()) {
                return Err(
                    "negative document predicates require raw capture, not display projections"
                        .into(),
                );
            }
            for call in calls.iter().filter(|call| {
                call.name == *name && (!root_only || call.run_id.as_deref() == Some(root))
            }) {
                if ok.is_some() && call.ok.is_none() {
                    return Err("requested tool outcome not captured".into());
                }
                if ok.is_some_and(|expected| call.ok != Some(expected)) {
                    continue;
                }
                for predicate in predicates {
                    let document = match predicate.document {
                        JournalToolDocument::Arguments => call.arguments.as_ref(),
                        JournalToolDocument::Result => call.result.as_ref(),
                        _ => None,
                    };
                    if document.is_none() {
                        return Err("required tool document unavailable or not JSON".into());
                    }
                }
            }
            let mut considered = 0;
            let mut outcome_matches = 0;
            let mut error_matches = 0;
            let mut predicate_matches = vec![0usize; predicates.len()];
            let mut predicate_mismatches = vec![None; predicates.len()];
            let mut observed_outcomes: Vec<serde_json::Value> = Vec::new();
            let mut outcome_bytes = 0;
            let mut outcomes_omitted = 0usize;
            let count = calls
                .iter()
                .filter(|call| {
                    if call.name != *name || (*root_only && call.run_id.as_deref() != Some(root)) {
                        return false;
                    }
                    considered += 1;
                    let outcome = call.safe_outcome();
                    let bytes = serde_json::to_vec(&outcome)
                        .expect("safe outcome serializes")
                        .len()
                        + 64;
                    if let Some(existing) = observed_outcomes
                        .iter_mut()
                        .find(|entry| entry["outcome"] == outcome)
                    {
                        existing["count"] = (existing["count"].as_u64().unwrap() + 1).into();
                    } else if observed_outcomes.len() < 16 && outcome_bytes + bytes <= 8192 {
                        outcome_bytes += bytes;
                        observed_outcomes.push(serde_json::json!({"outcome":outcome,"count":1}));
                    } else {
                        outcomes_omitted += 1;
                    }
                    if ok.is_some_and(|expected| call.ok != Some(expected)) {
                        return false;
                    }
                    outcome_matches += 1;
                    let error_match = error_contains.as_ref().is_none_or(|needle| {
                        call.ok == Some(false) && call.raw_result().contains(needle)
                    });
                    error_matches += usize::from(error_match);
                    let mut all_match = error_match;
                    for (index, predicate) in predicates.iter().enumerate() {
                        let document = match predicate.document {
                            JournalToolDocument::Arguments => call.arguments.as_ref(),
                            JournalToolDocument::Result => call.result.as_ref(),
                            _ => None,
                        };
                        let matched = predicate
                            .matches(document.and_then(|value| value.pointer(&predicate.path)));
                        predicate_matches[index] += usize::from(matched);
                        if !matched && predicate_mismatches[index].is_none() {
                            predicate_mismatches[index] = Some(predicate.mismatch(
                                document.and_then(|value| value.pointer(&predicate.path)),
                            ));
                        }
                        all_match &= matched;
                    }
                    all_match
                })
                .count() as u32;
            let predicate_mismatches: Vec<_> = predicate_mismatches
                .into_iter()
                .enumerate()
                .filter_map(|(index, first_mismatch)| {
                    first_mismatch.map(|first_mismatch| {
                        serde_json::json!({
                            "predicate_index":index,
                            "failure_count":outcome_matches - predicate_matches[index],
                            "first_mismatch":first_mismatch,
                        })
                    })
                })
                .collect();
            Ok((
                count >= *min && count <= *max,
                serde_json::json!({
                    "kind":"tool_count", "min":min, "max":max, "actual":count,
                    "considered":considered, "expected_ok":ok, "outcome_matches":outcome_matches,
                    "error_matches":error_contains.as_ref().map(|_| error_matches),
                    "predicate_matches":predicate_matches,
                    "predicate_mismatches":predicate_mismatches,
                    "observed_outcomes":observed_outcomes, "outcomes_omitted":outcomes_omitted,
                }),
            ))
        }
        Criterion::ExecutionToolSequence {
            tools,
            last_ok,
            require_settled: _,
            steps,
        } => {
            if !steps.is_empty() {
                return bound_execution_sequence(&calls, root, tools, steps, *last_ok)
                    .map_err(Into::into);
            }
            // A provider round completes before the next one is requested.
            // Slots within one round do not establish execution order.
            let mut calls: Vec<_> = calls
                .iter()
                .filter(|call| call.run_id.as_deref() == Some(root))
                .collect();
            if calls.iter().any(|call| call.round.is_none()) {
                return Err("tool ordering requires exact producer rounds".into());
            }
            calls.sort_by_key(|call| call.round);
            let mut calls = calls.into_iter();
            let mut previous_round = None;
            let mut last_call = None;
            for (position, name) in tools.iter().enumerate() {
                let final_call = position + 1 == tools.len();
                let mut ambiguous = false;
                last_call = calls.find(|call| {
                    if call.name != *name
                        || (final_call && last_ok.is_some_and(|expected| call.ok != Some(expected)))
                    {
                        return false;
                    }
                    if previous_round.is_some_and(|round| call.round <= Some(round)) {
                        ambiguous = true;
                        return false;
                    }
                    true
                });
                if last_call.is_none() {
                    if ambiguous {
                        return Err("same-round tool order is unavailable".into());
                    }
                    return Ok((
                        false,
                        serde_json::json!({"kind":"sequence", "matched":position, "expected":tools.len()}),
                    ));
                }
                previous_round = last_call.and_then(|call| call.round);
            }
            Ok((
                last_ok.is_none_or(|expected| last_call.and_then(|call| call.ok) == Some(expected)),
                serde_json::json!({"kind":"sequence", "matched":tools.len(), "expected":tools.len()}),
            ))
        }

        _ => unreachable!(),
    }
}

/// Evaluate every deterministic criterion in order. Required missing evidence
/// fails closed; optional criteria explicitly report their skipped scope.
pub fn evaluate_deterministic(
    criteria: &[Criterion],
    outcome: &RunOutcome,
) -> Vec<CriterionResult> {
    evaluate_deterministic_with_session(criteria, outcome, None)
}

/// Session-aware variant of [`evaluate_deterministic`]. The runner
/// calls this after loading the journal (if any).
#[derive(Default)]
struct WorkGraphSnapshotMutationEvidence {
    added_item_ids: std::collections::HashSet<String>,
    active_revision: bool,
    retired_revision: bool,
    cancelled_revision: bool,
    superseded_revision: bool,
}

fn work_graph_snapshot_mutation_evidence(
    declared_tasks: &std::collections::HashMap<String, u64>,
    tasks: &[serde_json::Value],
) -> WorkGraphSnapshotMutationEvidence {
    let mut evidence = WorkGraphSnapshotMutationEvidence::default();
    for task in tasks {
        let Some(item_id) = task.get("item_id").and_then(serde_json::Value::as_str) else {
            continue;
        };
        let state = task
            .get("declaration_state")
            .and_then(serde_json::Value::as_str);
        if item_id != "root"
            && !declared_tasks.contains_key(item_id)
            && !matches!(state, Some("cancelled" | "deleted"))
        {
            evidence.added_item_ids.insert(item_id.to_owned());
        }
        let Some(base_revision) = declared_tasks.get(item_id) else {
            continue;
        };
        let revision = task
            .get("item_revision")
            .and_then(serde_json::Value::as_u64)
            .or_else(|| task.get("revision").and_then(serde_json::Value::as_u64));
        if !revision.is_some_and(|revision| revision > *base_revision) {
            continue;
        }
        evidence.active_revision |= state == Some("active");
        evidence.cancelled_revision |= state == Some("cancelled");
        evidence.superseded_revision |= state == Some("superseded");
    }
    evidence.retired_revision = evidence.cancelled_revision || evidence.superseded_revision;
    evidence
}

#[allow(clippy::too_many_arguments)]
fn record_work_graph_snapshot_evidence(
    evidence: WorkGraphSnapshotMutationEvidence,
    accepted_mutation_evidence: &mut usize,
    accepted_addition: &mut bool,
    accepted_active_revision: &mut bool,
    accepted_retired_revision: &mut bool,
    accepted_cancelled_revision: &mut bool,
    accepted_superseded_revision: &mut bool,
    accepted_atomic_retire_and_add: &mut bool,
    require_cancelled_revision: bool,
    require_superseded_revision: bool,
) {
    let additions = !evidence.added_item_ids.is_empty();
    if !additions && !evidence.active_revision && !evidence.retired_revision {
        return;
    }
    *accepted_mutation_evidence += 1;
    *accepted_addition |= additions;
    *accepted_active_revision |= evidence.active_revision;
    *accepted_retired_revision |= evidence.retired_revision;
    *accepted_cancelled_revision |= evidence.cancelled_revision;
    *accepted_superseded_revision |= evidence.superseded_revision;
    let required_atomic_retirement = evidence.retired_revision
        && (!require_cancelled_revision || evidence.cancelled_revision)
        && (!require_superseded_revision || evidence.superseded_revision);
    *accepted_atomic_retire_and_add |= additions && required_atomic_retirement;
}

pub fn evaluate_deterministic_with_session(
    criteria: &[Criterion],
    outcome: &RunOutcome,
    session: Option<&SessionCapture>,
) -> Vec<CriterionResult> {
    evaluate_with_primary_executions(criteria, outcome, session, &[outcome])
}

/// Borrow physical executions, never the multi-step aggregate's mixed counters.
pub(crate) fn evaluate_with_primary_executions(
    criteria: &[Criterion],
    outcome: &RunOutcome,
    session: Option<&SessionCapture>,
    executions: &[&RunOutcome],
) -> Vec<CriterionResult> {
    let primary_cache = if criteria.iter().any(requires_exact_primary_cache_evidence) {
        primary_execution_cache_usage(executions)
    } else {
        None
    };
    criteria
        .iter()
        .map(|c| evaluate_one_with_primary_cache(c, outcome, session, primary_cache, executions))
        .collect()
}

fn requires_exact_primary_cache_evidence(criterion: &Criterion) -> bool {
    match criterion {
        Criterion::PromptCacheTokens {
            min_creation,
            max_creation,
            ..
        } => *min_creation > 0 || max_creation.is_some(),
        Criterion::AllOf { criteria } | Criterion::AnyOf { criteria } => {
            criteria.iter().any(requires_exact_primary_cache_evidence)
        }
        _ => false,
    }
}

pub(crate) fn primary_execution_cache_usage(
    executions: &[&RunOutcome],
) -> Option<astra_turn_types::NormalizedPromptCacheUsage> {
    primary_execution_evidence(
        executions,
        astra_turn_types::NormalizedPromptCacheUsage::default(),
        |capture| capture.primary_prompt_cache_usage(),
        |total, usage| {
            total.fresh_input_tokens = total
                .fresh_input_tokens
                .checked_add(usage.fresh_input_tokens)?;
            total.cache_read_tokens = total
                .cache_read_tokens
                .checked_add(usage.cache_read_tokens)?;
            total.cache_creation_tokens = total
                .cache_creation_tokens
                .checked_add(usage.cache_creation_tokens)?;
            total.checked_total_input_tokens()?;
            Some(())
        },
    )
}

pub(crate) fn primary_execution_cache_read(
    executions: &[&RunOutcome],
) -> Option<astra_turn_types::PromptCacheRead> {
    primary_execution_evidence(
        executions,
        astra_turn_types::PromptCacheRead::default(),
        |capture| capture.canonical_graph()?.primary_prompt_cache_read(),
        |total, read| {
            *total = total.checked_add(read)?;
            Some(())
        },
    )
}

pub(crate) fn primary_execution_cache_read_tokens(executions: &[&RunOutcome]) -> Option<u64> {
    primary_execution_evidence(
        executions,
        0_u64,
        |capture| capture.primary_prompt_cache_read_tokens(),
        |total, read| {
            *total = total.checked_add(read)?;
            Some(())
        },
    )
}

fn primary_execution_evidence<T: Copy>(
    executions: &[&RunOutcome],
    mut total: T,
    mut observe: impl FnMut(&crate::explain_capture::ExplainCapture) -> Option<T>,
    mut add: impl FnMut(&mut T, T) -> Option<()>,
) -> Option<T> {
    if executions.is_empty() {
        return None;
    }
    let mut scopes = std::collections::HashSet::new();
    for execution in executions {
        let capture = execution.explain_capture.as_ref()?;
        let usage = observe(capture)?;
        let mut local_scopes = std::collections::HashSet::new();
        for event in &capture.events {
            if execution.run_id.as_deref() != Some(event.run_id.as_str()) {
                return None;
            }
            local_scopes.insert((&event.run_id, &event.turn_id, &event.clock_domain_id));
        }
        // Overlapping execution archives are ambiguous, not extra billable work.
        if local_scopes.into_iter().any(|scope| !scopes.insert(scope)) {
            return None;
        }
        add(&mut total, usage)?;
    }
    Some(total)
}

/// A declaration can suppress automatic retry before its evidence is loaded.
/// This is not permission to pass: acceptance additionally needs a passing
/// branch and a real terminal outcome below.
pub(crate) fn has_exit_code_expectation(criteria: &[Criterion], code: i32) -> bool {
    code > 0
        && criteria.iter().any(|criterion| match criterion {
            Criterion::ExitCode { code: expected } => *expected == code,
            Criterion::AllOf { criteria } | Criterion::AnyOf { criteria } => {
                has_exit_code_expectation(criteria, code)
            }
            _ => false,
        })
}

/// Permit an explicitly expected negative terminal without treating it as
/// successful task completion. An unused ExitCode leaf in a failed alternative
/// is not a witness. Executor/protocol failures and outer timeouts remain fatal.
pub(crate) fn accepts_negative_terminal(
    criteria: &[Criterion],
    outcome: &RunOutcome,
    session: Option<&SessionCapture>,
) -> bool {
    let terminal_present = match (
        outcome.final_state.as_deref(),
        outcome.interruption_kind.as_deref(),
    ) {
        (Some("completed"), None) => true,
        (Some("interrupted"), Some(kind)) => !kind.trim().is_empty() && kind != "timeout",
        _ => false,
    };
    if outcome.exit_code <= 0
        || outcome
            .run_id
            .as_deref()
            .is_none_or(|id| id.trim().is_empty())
        || !terminal_present
    {
        return false;
    }
    fn witness(c: &Criterion, outcome: &RunOutcome, session: Option<&SessionCapture>) -> bool {
        match c {
            Criterion::ExitCode { code } => *code == outcome.exit_code,
            Criterion::AllOf { criteria } => {
                evaluate_one(c, outcome, session).passed
                    && criteria.iter().any(|c| witness(c, outcome, session))
            }
            Criterion::AnyOf { criteria } => criteria
                .iter()
                .any(|c| evaluate_one(c, outcome, session).passed && witness(c, outcome, session)),
            _ => false,
        }
    }
    criteria.iter().any(|c| witness(c, outcome, session))
}

/// Whether any criterion in the tree requires a loaded session capture.
pub fn requires_session_capture(criteria: &[Criterion]) -> bool {
    criteria.iter().any(criterion_requires_session_capture)
}

/// Return the explicit settlement target from any unconditional subsystem
/// health assertion. This retains the runner-wide health mode's historical
/// support for future subsystem names while keeping `AnyOf` fail-closed.
pub fn unconditional_settled_subsystem(criteria: &[Criterion]) -> Option<String> {
    criteria.iter().find_map(|criterion| match criterion {
        Criterion::SessionSubsystemHealthy { settled_subsystem } => settled_subsystem.clone(),
        Criterion::AllOf { criteria } => unconditional_settled_subsystem(criteria),
        _ => None,
    })
}

/// Whether a criterion tree contains an unconditional subsystem health
/// assertion. Nested `AllOf` assertions remain mandatory; `AnyOf` branches do
/// not suppress the runner's injected hard gate.
pub fn has_unconditional_session_subsystem_health(criteria: &[Criterion]) -> bool {
    criteria.iter().any(|criterion| match criterion {
        Criterion::SessionSubsystemHealthy { .. } => true,
        Criterion::AllOf { criteria } => has_unconditional_session_subsystem_health(criteria),
        _ => false,
    })
}

/// Whether a hard criterion will use durable session evidence to certify a
/// run. Optional/quality-only session projections may legitimately skip when
/// evidence is unavailable; hard evidence must additionally be bound to the
/// current terminal run identity.
pub fn requires_durable_run_binding(criteria: &[Criterion]) -> bool {
    criteria.iter().any(|criterion| {
        criterion_requires_session_capture(criterion)
            && criterion_severity(criterion) == CriterionSeverity::Hard
    })
}

fn criterion_requires_session_capture(c: &Criterion) -> bool {
    match c {
        Criterion::SessionEventCount { .. }
        | Criterion::ExecutionToolCount { .. }
        | Criterion::ExecutionToolSequence { .. }
        | Criterion::ExecutionChildResultsAdopted { .. }
        | Criterion::SessionChildResultAdopted { .. }
        | Criterion::SessionSubsystemHealthy { .. }
        | Criterion::JournalToolCalled { .. }
        | Criterion::JournalTurnToolHidden { .. }
        | Criterion::JournalToolCallCount { .. }
        | Criterion::JournalToolOutcomeCount { .. }
        | Criterion::JournalToolSuccessRatio { .. }
        | Criterion::JournalToolJson { .. }
        | Criterion::JournalToolJsonContains { .. }
        | Criterion::JournalToolSequence { .. }
        | Criterion::JournalToolPrecedence { .. }
        | Criterion::JournalWorkItemExecutionFromStart { .. }
        | Criterion::JournalWorkReplacementLifecycle { .. }
        | Criterion::JournalWorkGraphPatch { .. }
        | Criterion::JournalToolArgumentSet { .. }
        | Criterion::JournalDistinctArtifactReads { .. }
        | Criterion::JournalArtifactConsumed { .. }
        | Criterion::JournalToolValueFlow { .. }
        | Criterion::JournalToolValueFlowBound { .. }
        | Criterion::PipelineAlertCount { .. }
        | Criterion::PipelineAvgCacheHitRatio { .. }
        | Criterion::ProviderPromptCacheReadNonregressionRatio { .. }
        | Criterion::ProviderStablePrefixCacheCoverage { .. } => true,
        Criterion::AnyOf { criteria } | Criterion::AllOf { criteria } => {
            requires_session_capture(criteria)
        }
        _ => false,
    }
}

pub(crate) fn requires_judger_evidence(criteria: &[Criterion]) -> bool {
    criteria.iter().any(|criterion| match criterion {
        Criterion::Judger { .. } | Criterion::HardJudger { .. } => true,
        Criterion::AnyOf { criteria } | Criterion::AllOf { criteria } => {
            requires_judger_evidence(criteria)
        }
        _ => false,
    })
}

pub(crate) fn requires_execution_capture(criteria: &[Criterion]) -> bool {
    criteria.iter().any(|criterion| match criterion {
        Criterion::ExecutionChildResultsAdopted { .. }
        | Criterion::ExecutionToolCount { .. }
        | Criterion::ExecutionToolSequence { .. }
        | Criterion::ExecutionChildCount { .. }
        | Criterion::JournalToolValueFlowBound {
            all_consumers: true,
            ..
        } => true,
        Criterion::AnyOf { criteria } | Criterion::AllOf { criteria } => {
            requires_execution_capture(criteria)
        }
        _ => false,
    })
}

fn requires_complete_journal_value_flow(criterion: &Criterion) -> bool {
    match criterion {
        Criterion::JournalToolValueFlowBound {
            all_consumers: true,
            ..
        } => true,
        Criterion::AnyOf { criteria } | Criterion::AllOf { criteria } => {
            criteria.iter().any(requires_complete_journal_value_flow)
        }
        _ => false,
    }
}

pub(crate) fn requires_execution_transcript(criteria: &[Criterion]) -> bool {
    criteria.iter().any(|criterion| match criterion {
        Criterion::ExecutionChildResultsAdopted { .. } => true,
        Criterion::AnyOf { criteria } | Criterion::AllOf { criteria } => {
            requires_execution_transcript(criteria)
        }
        _ => false,
    })
}

pub(crate) fn requires_execution_run_events(criteria: &[Criterion]) -> bool {
    criteria.iter().any(|criterion| match criterion {
        Criterion::ExecutionChildResultsAdopted { children, .. } => children
            .iter()
            .any(|child| child.initial_thinking.is_some() || child.logical_rounds.is_some()),
        Criterion::AnyOf { criteria } | Criterion::AllOf { criteria } => {
            requires_execution_run_events(criteria)
        }
        _ => false,
    })
}

fn missing_required_session(c: &Criterion, label: &str) -> CriterionResult {
    CriterionResult {
        criterion: c.clone(),
        severity: criterion_severity(c),
        passed: false,
        detail: format!(
            "{label} FAILED: no session loaded (enable debug_log: true / --capture-session)"
        ),
        full_detail: None,
        score: None,
    }
}

const SESSION_TOOL_RESULT_ARTIFACT_PREFIX: &str = "artifact://session/tool-result/";

fn is_flow_scalar(value: &serde_json::Value) -> bool {
    match value {
        serde_json::Value::String(value) => !value.trim().is_empty(),
        serde_json::Value::Number(_) | serde_json::Value::Bool(_) => true,
        serde_json::Value::Null | serde_json::Value::Array(_) | serde_json::Value::Object(_) => {
            false
        }
    }
}

fn is_false(value: &bool) -> bool {
    !value
}

fn bounded_flow_producer_value(
    call: &crate::session_capture::JournalToolCall,
    document: JournalToolDocument,
    path: &str,
    capture: Option<&regex::Regex>,
    capture_requested: bool,
    preserve_capture_string: bool,
) -> Option<serde_json::Value> {
    let value = if document == JournalToolDocument::RunId {
        path.is_empty()
            .then(|| call.run_id.clone().map(serde_json::Value::String))
            .flatten()
    } else {
        journal_tool_document(call, document)
            .and_then(|value| value.pointer(path))
            .cloned()
    }?;
    let value = if capture_requested {
        let captured = capture?
            .captures(value.as_str()?)?
            .get(1)?
            .as_str()
            .to_owned();
        if preserve_capture_string {
            serde_json::Value::String(captured)
        } else {
            serde_json::from_str(&captured).unwrap_or(serde_json::Value::String(captured))
        }
    } else {
        value
    };
    is_flow_scalar(&value).then_some(value)
}

fn bounded_flow_destination_matches(
    source: &serde_json::Value,
    destination: &serde_json::Value,
    capture: Option<&regex::Regex>,
    capture_requested: bool,
    exact: bool,
) -> bool {
    if capture_requested {
        return source
            .as_str()
            .zip(destination.as_str())
            .is_some_and(|(source, text)| {
                capture
                    .and_then(|regex| regex.captures(text))
                    .and_then(|captures| captures.get(1))
                    .is_some_and(|matched| matched.as_str() == source)
            });
    }
    if exact {
        source == destination
    } else {
        value_flows_into(source, destination)
    }
}

fn value_flows_into(source: &serde_json::Value, destination: &serde_json::Value) -> bool {
    if !is_flow_scalar(source) {
        return false;
    }
    match destination {
        value if value == source => true,
        serde_json::Value::Array(values) => {
            values.iter().any(|value| value_flows_into(source, value))
        }
        serde_json::Value::Object(values) => {
            values.values().any(|value| value_flows_into(source, value))
        }
        _ => false,
    }
}

/// Resolve a small, deliberately typed extension of RFC 6901 pointers for
/// durable evidence projections. A `*` segment walks every child of an array
/// or object, so a criterion can prove that a scalar appeared in any element
/// of a provider result without binding the oracle to ranking/index order.
fn flow_destinations_at_path<'a>(
    document: &'a serde_json::Value,
    path: &str,
) -> Vec<&'a serde_json::Value> {
    if path.is_empty() {
        return vec![document];
    }
    let Some(segments) = path.strip_prefix('/').map(|rest| rest.split('/')) else {
        return Vec::new();
    };
    let mut current = vec![document];
    for encoded in segments {
        let segment = encoded.replace("~1", "/").replace("~0", "~");
        let mut next = Vec::new();
        for value in current {
            match value {
                serde_json::Value::Array(values) if segment == "*" => {
                    next.extend(values.iter());
                }
                serde_json::Value::Object(values) if segment == "*" => {
                    next.extend(values.values());
                }
                serde_json::Value::Array(values) => {
                    if let Ok(index) = segment.parse::<usize>()
                        && let Some(value) = values.get(index)
                    {
                        next.push(value);
                    }
                }
                serde_json::Value::Object(values) => {
                    if let Some(value) = values.get(&segment) {
                        next.push(value);
                    }
                }
                _ => {}
            }
        }
        if next.is_empty() {
            return Vec::new();
        }
        current = next;
    }
    current
}

fn call_matches_predicate(
    call: &crate::session_capture::JournalToolCall,
    predicate: Option<&JournalJsonPredicate>,
) -> bool {
    let Some(predicate) = predicate else {
        return true;
    };
    let document = journal_tool_document(call, predicate.document);
    predicate.matches(document.and_then(|value| value.pointer(&predicate.path)))
}

fn journal_tool_document(
    call: &crate::session_capture::JournalToolCall,
    document: JournalToolDocument,
) -> Option<&serde_json::Value> {
    match document {
        JournalToolDocument::Arguments => call.arguments.as_ref(),
        JournalToolDocument::Result => call.result.as_ref(),
        JournalToolDocument::Error => call.error.as_ref(),
        JournalToolDocument::RuntimeMetadata => Some(&call.runtime_metadata),
        // RunId is a virtual scalar handled by the bounded value-flow
        // evaluator; it has no borrowed JSON document on the call itself.
        JournalToolDocument::RunId => None,
    }
}

fn journal_tool_missing_optional_property(value: &serde_json::Value, path: &str) -> bool {
    let Some((parent_path, property)) = path.rsplit_once('/') else {
        return false;
    };
    let parent = if parent_path.is_empty() {
        Some(value)
    } else {
        value.pointer(parent_path)
    };
    let Some(parent) = parent.and_then(serde_json::Value::as_object) else {
        return false;
    };
    let property = property.replace("~1", "/").replace("~0", "~");
    !parent.contains_key(&property)
}

fn call_matches_predicates(
    call: &crate::session_capture::JournalToolCall,
    predicates: &[JournalJsonPredicate],
) -> bool {
    predicates
        .iter()
        .all(|predicate| call_matches_predicate(call, Some(predicate)))
}

fn collect_session_artifact_handles(
    value: &serde_json::Value,
    handles: &mut std::collections::HashSet<String>,
) {
    match value {
        serde_json::Value::String(text) => {
            for (start, _) in text.match_indices(SESSION_TOOL_RESULT_ARTIFACT_PREFIX) {
                let suffix = &text[start + SESSION_TOOL_RESULT_ARTIFACT_PREFIX.len()..];
                let token_len = suffix
                    .bytes()
                    .take_while(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
                    .count();
                if token_len > 0 {
                    handles.insert(format!(
                        "{SESSION_TOOL_RESULT_ARTIFACT_PREFIX}{}",
                        &suffix[..token_len]
                    ));
                }
            }
        }
        serde_json::Value::Array(values) => {
            for value in values {
                collect_session_artifact_handles(value, handles);
            }
        }
        serde_json::Value::Object(fields) => {
            for value in fields.values() {
                collect_session_artifact_handles(value, handles);
            }
        }
        serde_json::Value::Null | serde_json::Value::Bool(_) | serde_json::Value::Number(_) => {}
    }
}

fn parse_complete_text_json(outcome: &RunOutcome) -> Result<serde_json::Value, String> {
    serde_json::from_str(outcome.text.trim())
        .map_err(|error| format!("assistant text is not exactly one JSON value: {error}"))
}

fn required_json_array<'a>(
    document: &'a serde_json::Value,
    path: &str,
    label: &str,
) -> Result<&'a Vec<serde_json::Value>, String> {
    document
        .pointer(path)
        .ok_or_else(|| format!("{label} pointer {path:?} is absent"))?
        .as_array()
        .ok_or_else(|| format!("{label} pointer {path:?} is not an array"))
}

fn required_relative_string<'a>(
    document: &'a serde_json::Value,
    path: &str,
    label: &str,
) -> Result<&'a str, String> {
    document
        .pointer(path)
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| format!("{label} pointer {path:?} is not a non-empty string"))
}

fn validate_existing_dag_nodes(ids: &[String]) -> Result<BTreeSet<String>, String> {
    let mut unique = BTreeSet::new();
    for id in ids {
        if id.trim().is_empty() || !unique.insert(id.clone()) {
            return Err(format!(
                "existing DAG node id is empty or duplicated: {id:?}"
            ));
        }
    }
    Ok(unique)
}

fn validate_text_json_dag(
    document: &serde_json::Value,
    nodes_path: &str,
    node_id_path: &str,
    node_required_string_paths: &[String],
    existing_node_ids: &[String],
    edge_paths: [&str; 3],
) -> Result<(usize, usize), String> {
    let [edges_path, predecessor_path, successor_path] = edge_paths;
    let nodes = required_json_array(document, nodes_path, "nodes")?;
    let edges = required_json_array(document, edges_path, "edges")?;
    if nodes.is_empty() && existing_node_ids.is_empty() {
        return Err("nodes array is empty".into());
    }

    let mut node_ids = validate_existing_dag_nodes(existing_node_ids)?;
    for (index, node) in nodes.iter().enumerate() {
        let id = required_relative_string(node, node_id_path, &format!("nodes[{index}]"))?;
        for path in node_required_string_paths {
            required_relative_string(node, path, &format!("nodes[{index}]"))?;
        }
        if !node_ids.insert(id.to_string()) {
            return Err(format!("duplicate node id {id:?}"));
        }
    }

    let mut outgoing: BTreeMap<String, Vec<String>> =
        node_ids.iter().map(|id| (id.clone(), Vec::new())).collect();
    let mut indegree: BTreeMap<String, usize> = node_ids.iter().map(|id| (id.clone(), 0)).collect();
    let mut unique_edges = BTreeSet::new();

    for (index, edge) in edges.iter().enumerate() {
        let predecessor = required_relative_string(
            edge,
            predecessor_path,
            &format!("edges[{index}].predecessor"),
        )?;
        let successor =
            required_relative_string(edge, successor_path, &format!("edges[{index}].successor"))?;
        if predecessor == successor {
            return Err(format!("edge {index} is a self-cycle on {predecessor:?}"));
        }
        if !node_ids.contains(predecessor) || !node_ids.contains(successor) {
            return Err(format!(
                "edge {index} references undeclared endpoint {predecessor:?} -> {successor:?}"
            ));
        }
        if !unique_edges.insert((predecessor.to_string(), successor.to_string())) {
            return Err(format!("duplicate edge {predecessor:?} -> {successor:?}"));
        }
        outgoing
            .get_mut(predecessor)
            .expect("declared predecessor has adjacency entry")
            .push(successor.to_string());
        *indegree
            .get_mut(successor)
            .expect("declared successor has indegree entry") += 1;
    }

    let mut ready: VecDeque<String> = indegree
        .iter()
        .filter(|(_, degree)| **degree == 0)
        .map(|(id, _)| id.clone())
        .collect();
    let mut visited = 0usize;
    while let Some(id) = ready.pop_front() {
        visited += 1;
        for successor in outgoing.get(&id).into_iter().flatten() {
            let degree = indegree
                .get_mut(successor)
                .expect("adjacency endpoint has indegree entry");
            *degree -= 1;
            if *degree == 0 {
                ready.push_back(successor.clone());
            }
        }
    }
    if visited != node_ids.len() {
        return Err(format!(
            "graph contains a cycle (visited {visited} of {} nodes)",
            node_ids.len()
        ));
    }
    Ok((node_ids.len(), unique_edges.len()))
}

fn fanout_launch_set_proven(
    session: &SessionCapture,
    spawn: &crate::session_capture::JournalEvent,
    calls: &[crate::session_capture::JournalToolCall],
) -> bool {
    fn identity(
        slot: &serde_json::Value,
        run: &serde_json::Value,
        agent: &serde_json::Value,
    ) -> Option<(u64, String, String)> {
        Some((
            slot.as_u64()?,
            run.as_str().filter(|s| !s.is_empty())?.into(),
            agent.as_str().filter(|s| !s.is_empty())?.into(),
        ))
    }
    let Some(group) = spawn
        .raw
        .pointer("/metadata/fanout_slot/group_id")
        .and_then(serde_json::Value::as_str)
        .filter(|id| !id.is_empty())
    else {
        return false;
    };
    let Some(parent) = spawn
        .raw
        .pointer("/metadata/parent_run_id")
        .and_then(serde_json::Value::as_str)
        .filter(|id| !id.is_empty())
    else {
        return false;
    };
    let mut spawned = BTreeSet::new();
    let mut run_ids = BTreeSet::new();
    let mut agent_ids = BTreeSet::new();
    let mut slots = BTreeSet::new();
    for event in &session.events {
        if event.event_type != "agent_spawned"
            || event
                .raw
                .pointer("/metadata/fanout_slot/group_id")
                .and_then(serde_json::Value::as_str)
                != Some(group)
            || event
                .raw
                .pointer("/metadata/parent_run_id")
                .and_then(serde_json::Value::as_str)
                != Some(parent)
        {
            continue;
        }
        let metadata = &event.raw["metadata"];
        let Some(row) = identity(
            &metadata["fanout_slot"]["slot_index"],
            &metadata["run_id"],
            &metadata["agent_id"],
        ) else {
            return false;
        };
        if !slots.insert(row.0)
            || !run_ids.insert(row.1.clone())
            || !agent_ids.insert(row.2.clone())
        {
            return false;
        }
        spawned.insert(row);
        if spawned.len() > 50 {
            return false;
        }
    }
    let mut receipts = calls.iter().filter(|call| {
        call.name == "agent_fanout"
            && call.ok == Some(true)
            && call.run_id.as_deref() == Some(parent)
            && call
                .arguments
                .as_ref()
                .and_then(|args| args.get("action"))
                .and_then(serde_json::Value::as_str)
                == Some("start")
            && call
                .result
                .as_ref()
                .and_then(|result| result.get("group_id"))
                .and_then(serde_json::Value::as_str)
                == Some(group)
    });
    let Some(receipt) = receipts.next() else {
        return false;
    };
    if receipts.next().is_some() {
        return false;
    }
    let result = receipt.result.as_ref().unwrap();
    if result
        .pointer("/fanout/parent_run_id")
        .and_then(serde_json::Value::as_str)
        != Some(parent)
    {
        return false;
    }
    let Some(agents) = result.get("agents").and_then(serde_json::Value::as_array) else {
        return false;
    };
    if agents.is_empty()
        || agents.len() != spawned.len()
        || receipt
            .arguments
            .as_ref()
            .and_then(|args| args.get("target_count"))
            .and_then(serde_json::Value::as_u64)
            != Some(agents.len() as u64)
    {
        return false;
    }
    let launched: Option<BTreeSet<_>> = agents
        .iter()
        .map(|agent| identity(&agent["slot_index"], &agent["run_id"], &agent["agent_id"]))
        .collect();
    launched.is_some_and(|launched| launched.len() == agents.len() && launched == spawned)
}

/// Prove a complete terminal result from the parent's bounded reads. Pages
/// remain evidence from one immutable child result, not a new storage replica.
fn assemble_fanout_result_reads(
    calls: &[crate::session_capture::JournalToolCall],
    parent: &str,
    group: &str,
    body: &serde_json::Value,
    through_round: u32,
) -> Option<serde_json::Value> {
    let agent = body.get("agent_id")?.as_str()?;
    let run = body.get("run_id")?.as_str()?;
    let metadata = body.as_object()?;
    let mut pages = Vec::new();
    let mut total = None;
    for call in calls {
        if call.name != "agent_fanout"
            || call.ok != Some(true)
            || call.run_id.as_deref() != Some(parent)
            || !call.round.is_some_and(|round| round <= through_round)
        {
            continue;
        }
        let Some(args) = call.arguments.as_ref() else {
            continue;
        };
        let Some(result) = call.result.as_ref() else {
            continue;
        };
        if args["action"] != "get_results"
            || args["group_id"] != group
            || result["group_id"] != group
            || result["fanout"]["parent_run_id"] != parent
        {
            continue;
        }
        let slots = result.get("results")?.as_array()?;
        for slot in slots {
            if slot["agent_id"] != agent || slot["run_id"] != run {
                continue;
            }
            let page = slot.get("result")?.as_object()?;
            if page.len() != metadata.len()
                || metadata
                    .iter()
                    .any(|(key, value)| key != "result" && page.get(key) != Some(value))
            {
                return None;
            }
            let text = page.get("result")?.as_str()?;
            let start = usize::try_from(slot.get("result_start_offset")?.as_u64()?).ok()?;
            let end = usize::try_from(slot.get("result_end_offset")?.as_u64()?).ok()?;
            let bytes = usize::try_from(slot.get("result_bytes")?.as_u64()?).ok()?;
            if total.is_some_and(|total| total != bytes) {
                return None;
            }
            total = Some(bytes);
            // Aggregate previews consume no bytes. Their continuation starts
            // at zero even though the presentation contains a text prefix.
            // Only the producer's explicit aggregate read scope can identify
            // these receipts; a malformed slot page must still fail closed.
            if !text.is_empty()
                && start == 0
                && end == 0
                && slot.get("result_truncated")?.as_bool()?
                && args
                    .get("slot_index")
                    .is_none_or(serde_json::Value::is_null)
                && result.pointer("/result_read/slot_index") == Some(&serde_json::Value::Null)
                && result
                    .pointer("/result_read/offset")
                    .and_then(serde_json::Value::as_u64)
                    == Some(0)
            {
                continue;
            }
            if end < start
                || end > bytes
                || end - start != text.len()
                || slot.get("result_truncated")?.as_bool()? != (start > 0 || end < bytes)
            {
                return None;
            }
            pages.push((start, end, text.as_bytes()));
        }
    }
    pages.sort_by_key(|(start, end, _)| (*start, *end));
    let mut assembled = Vec::new();
    for (start, end, text) in pages {
        if start > assembled.len() {
            return None;
        }
        let overlap = end.min(assembled.len()) - start;
        if assembled[start..start + overlap] != text[..overlap] {
            return None;
        }
        if end > assembled.len() {
            assembled.extend_from_slice(&text[overlap..]);
        }
    }
    if assembled.is_empty() || Some(assembled.len()) != total {
        return None;
    }
    let mut complete = body.clone();
    complete["result"] = serde_json::Value::String(String::from_utf8(assembled).ok()?);
    Some(complete)
}

fn child_result_adoption_proven(
    session: &SessionCapture,
    expected_result: Option<&str>,
    spawn_match: Option<&SessionEventFieldMatch>,
    allow_get_result: bool,
) -> bool {
    let expected_hash =
        expected_result.map(|result| format!("{:x}", Sha256::digest(result.as_bytes())));
    let calls = session.journal_tool_calls();
    let events = &session.events;
    if expected_result.is_none()
        && (spawn_match.is_none()
            || events
                .iter()
                .filter(|event| {
                    event.event_type == "agent_spawned"
                        && spawn_match.is_some_and(|predicate| {
                            event.raw.pointer(&predicate.path) == Some(&predicate.equals)
                        })
                })
                .count()
                != 1)
    {
        return false;
    }
    events
        .iter()
        .enumerate()
        .filter(|(_, event)| {
            event.event_type == "agent_spawned"
                && spawn_match.is_none_or(|predicate| {
                    event.raw.pointer(&predicate.path) == Some(&predicate.equals)
                })
        })
        .any(|(spawn_index, spawn)| {
            if spawn
                .raw
                .pointer("/metadata/fanout_slot")
                .is_some_and(|slot| !slot.is_null())
                && !fanout_launch_set_proven(session, spawn, &calls)
            {
                return false;
            }
            let Some(child_run_id) = spawn
                .raw
                .pointer("/metadata/run_id")
                .and_then(serde_json::Value::as_str)
            else {
                return false;
            };
            let Some(child_agent_id) = spawn
                .raw
                .pointer("/metadata/agent_id")
                .and_then(serde_json::Value::as_str)
            else {
                return false;
            };
            let Some(parent_run_id) = spawn
                .raw
                .pointer("/metadata/parent_run_id")
                .and_then(serde_json::Value::as_str)
            else {
                return false;
            };
            if child_run_id.is_empty() || child_agent_id.is_empty() || parent_run_id.is_empty() {
                return false;
            }
            let terminated = events.iter().position(|event| {
                event.event_type == "agent_terminated"
                    && event
                        .raw
                        .pointer("/metadata/run_id")
                        .and_then(serde_json::Value::as_str)
                        == Some(child_run_id)
                    && event
                        .raw
                        .pointer("/metadata/agent_id")
                        .and_then(serde_json::Value::as_str)
                        == Some(child_agent_id)
                    && event
                        .raw
                        .pointer("/metadata/status")
                        .and_then(serde_json::Value::as_str)
                        == Some("completed")
            });
            if terminated.is_none()
                || (expected_result.is_none()
                    && terminated.is_none_or(|index| index <= spawn_index))
            {
                return false;
            }
            if allow_get_result && {
                calls.iter().any(|call| {
                    let Some(arguments) = call.arguments.as_ref() else {
                        return false;
                    };
                    let Some(result) = call.result.as_ref() else {
                        return false;
                    };
                    if call.ok != Some(true) || call.run_id.as_deref() != Some(parent_run_id) {
                        return false;
                    }
                    let action = arguments.get("action").and_then(serde_json::Value::as_str);
                    let assembled;
                    let result = if call.name == "agent"
                        && action == Some("get_result")
                        && arguments
                            .get("agent_id")
                            .and_then(serde_json::Value::as_str)
                            == Some(child_agent_id)
                    {
                        result
                    } else if call.name == "agent_fanout" && action == Some("get_results") {
                        let Some(group_id) = spawn
                            .raw
                            .pointer("/metadata/fanout_slot/group_id")
                            .and_then(serde_json::Value::as_str)
                            .filter(|id| !id.is_empty())
                        else {
                            return false;
                        };
                        if arguments
                            .get("group_id")
                            .and_then(serde_json::Value::as_str)
                            != Some(group_id)
                            || result.get("group_id").and_then(serde_json::Value::as_str)
                                != Some(group_id)
                            || result
                                .pointer("/fanout/parent_run_id")
                                .and_then(serde_json::Value::as_str)
                                != Some(parent_run_id)
                        {
                            return false;
                        }
                        let Some(slot) = result
                            .get("results")
                            .and_then(serde_json::Value::as_array)
                            .and_then(|slots| {
                                slots.iter().find(|slot| {
                                    slot.get("agent_id").and_then(serde_json::Value::as_str)
                                        == Some(child_agent_id)
                                        && slot.get("run_id").and_then(serde_json::Value::as_str)
                                            == Some(child_run_id)
                                })
                            })
                        else {
                            return false;
                        };
                        let Some(body) = slot.get("result") else {
                            return false;
                        };
                        let Some(round) = call.round else {
                            return false;
                        };
                        assembled = match assemble_fanout_result_reads(
                            &calls,
                            parent_run_id,
                            group_id,
                            body,
                            round,
                        ) {
                            Some(result) => result,
                            None => return false,
                        };
                        &assembled
                    } else {
                        return false;
                    };
                    // The shared wire contract identifies a normally ended
                    // child with an available result, not semantic task success.
                    astra_turn_core::orchestration::agent_result_wire::agent_tool_structured_result_class(result)
                        == Some(astra_turn_core::orchestration::agent_result_wire::AGENT_RESULT_CLASS_SUCCESS)
                        && result.get("agent_id").and_then(serde_json::Value::as_str)
                            == Some(child_agent_id)
                        && result.get("run_id").and_then(serde_json::Value::as_str)
                            == Some(child_run_id)
                        && result
                            .get("result")
                            .and_then(serde_json::Value::as_str)
                            .is_some_and(|result| {
                                !result.is_empty()
                                    && expected_result.is_none_or(|expected| result == expected)
                            })
                        && (expected_result.is_some()
                            || call.round.is_some_and(|round| {
                                events.iter().any(|event| {
                                    event.event_type == "trace_span"
                                        && event
                                            .raw
                                            .pointer("/metadata/attrs/outcome")
                                            .and_then(serde_json::Value::as_str)
                                            == Some("finalization_accepted")
                                        && event
                                            .raw
                                            .pointer("/metadata/attrs/parent_run_id")
                                            .and_then(serde_json::Value::as_str)
                                            == Some(parent_run_id)
                                        && event
                                            .raw
                                            .pointer("/metadata/attrs/round_index")
                                            .and_then(serde_json::Value::as_str)
                                            .and_then(|value| value.parse::<u32>().ok())
                                            .is_some_and(|final_round| final_round > round)
                                })
                            }))
                })
            } {
                return true;
            }
            events
                .iter()
                .enumerate()
                .filter(|(_, event)| event.event_type == "trace_span")
                .any(|(adoption_index, adoption)| {
                    if adoption
                        .raw
                        .pointer("/metadata/attrs/outcome")
                        .and_then(serde_json::Value::as_str)
                        != Some("results_adopted")
                        || adoption
                            .raw
                            .pointer("/metadata/attrs/parent_run_id")
                            .and_then(serde_json::Value::as_str)
                            != Some(parent_run_id)
                    {
                        return false;
                    }
                    let children = adoption
                        .raw
                        .pointer("/metadata/attrs/children")
                        .and_then(serde_json::Value::as_str)
                        .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok());
                    let staged_hash = expected_hash.clone().or_else(|| {
                        events[..adoption_index].iter().enumerate().rev().find_map(
                            |(staged_index, event)| {
                                if terminated.is_none_or(|index| index >= staged_index)
                                    || event.event_type != "trace_span"
                                    || event
                                        .raw
                                        .pointer("/metadata/attrs/outcome")
                                        .and_then(serde_json::Value::as_str)
                                        != Some("results_staged")
                                    || event
                                        .raw
                                        .pointer("/metadata/attrs/parent_run_id")
                                        .and_then(serde_json::Value::as_str)
                                        != Some(parent_run_id)
                                {
                                    return None;
                                }
                                let children: serde_json::Value = serde_json::from_str(
                                    event.raw.pointer("/metadata/attrs/children")?.as_str()?,
                                )
                                .ok()?;
                                children.as_array()?.iter().find_map(|child| {
                                    if child.get("run_id").and_then(serde_json::Value::as_str)
                                        != Some(child_run_id)
                                        || child.get("agent_id").and_then(serde_json::Value::as_str)
                                            != Some(child_agent_id)
                                        || child.get("status").and_then(serde_json::Value::as_str)
                                            != Some("completed")
                                        || child
                                            .get("result_truncated")
                                            .and_then(serde_json::Value::as_bool)
                                            != Some(false)
                                    {
                                        return None;
                                    }
                                    let hash = child.get("result_sha256")?.as_str()?;
                                    (hash.len() == 64
                                        && hash.bytes().all(|byte| byte.is_ascii_hexdigit()))
                                    .then(|| hash.to_string())
                                })
                            },
                        )
                    });
                    let Some(staged_hash) = staged_hash else {
                        return false;
                    };
                    let matched_child = children
                        .as_ref()
                        .and_then(serde_json::Value::as_array)
                        .is_some_and(|children| {
                            children.iter().any(|child| {
                                child.get("run_id").and_then(serde_json::Value::as_str)
                                    == Some(child_run_id)
                                    && child.get("agent_id").and_then(serde_json::Value::as_str)
                                        == Some(child_agent_id)
                                    && child.get("status").and_then(serde_json::Value::as_str)
                                        == Some("completed")
                                    && child
                                        .get("result_sha256")
                                        .and_then(serde_json::Value::as_str)
                                        == Some(staged_hash.as_str())
                                    && child
                                        .get("result_truncated")
                                        .and_then(serde_json::Value::as_bool)
                                        == Some(false)
                            })
                        });
                    matched_child
                        && events.iter().skip(adoption_index + 1).any(|event| {
                            event.event_type == "trace_span"
                                && event
                                    .raw
                                    .pointer("/metadata/attrs/outcome")
                                    .and_then(serde_json::Value::as_str)
                                    == Some("finalization_accepted")
                                && event
                                    .raw
                                    .pointer("/metadata/attrs/parent_run_id")
                                    .and_then(serde_json::Value::as_str)
                                    == Some(parent_run_id)
                        })
                })
        })
}

fn evaluate_one(
    c: &Criterion,
    outcome: &RunOutcome,
    session: Option<&SessionCapture>,
) -> CriterionResult {
    let primary_cache = if requires_exact_primary_cache_evidence(c) {
        primary_execution_cache_usage(&[outcome])
    } else {
        None
    };
    evaluate_one_with_primary_cache(c, outcome, session, primary_cache, &[outcome])
}

fn evaluate_one_with_primary_cache(
    c: &Criterion,
    outcome: &RunOutcome,
    session: Option<&SessionCapture>,
    primary_cache: Option<astra_turn_types::NormalizedPromptCacheUsage>,
    executions: &[&RunOutcome],
) -> CriterionResult {
    if let Some(capture) = session
        && (capture.skipped_lines > 0
            || capture.dropped_lines > 0
            || capture.has_integrity_errors())
        && criterion_requires_session_capture(c)
    {
        let incomplete = format!(
            "session evidence incomplete (malformed={}, dropped={}, integrity_errors={})",
            capture.skipped_lines, capture.dropped_lines, capture.integrity_errors
        );
        if criterion_allows_incomplete_capture(c) {
            return CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed: true,
                detail: format!("{incomplete}; optional criterion skipped"),
                full_detail: None,
                score: Some(1.0),
            };
        }
        return CriterionResult {
            criterion: c.clone(),
            severity: criterion_severity(c),
            passed: false,
            detail: incomplete,
            full_detail: requires_complete_journal_value_flow(c)
                .then(|| serde_json::json!({"kind":"unavailable"}).to_string()),
            score: Some(0.0),
        };
    }

    match c {
        Criterion::ToolCalled { name } => {
            let hit = outcome.tools_used.iter().any(|t| t == name);
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed: hit,
                detail: if hit {
                    format!("tool {name} was called")
                } else {
                    format!(
                        "tool {name} NOT called (tools_used: {:?})",
                        outcome.tools_used
                    )
                },
                full_detail: None,
                score: None,
            }
        }
        Criterion::FinalState { expect } => {
            let actual = outcome.final_state.as_deref().unwrap_or("missing");
            let pass = actual == expect;
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed: pass,
                detail: format!("final_state={actual} (expected {expect})"),
                full_detail: None,
                score: None,
            }
        }
        Criterion::InterruptionKind { expect } => {
            let actual = outcome.interruption_kind.as_deref().unwrap_or("missing");
            let pass = actual == expect;
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed: pass,
                detail: format!("interruption_kind={actual} (expected {expect})"),
                full_detail: None,
                score: None,
            }
        }
        Criterion::ToolResultClassCount { class, min, max } => {
            let count = outcome.tool_result_class_counts.get(class).copied();
            let pass = count.is_some_and(|count| count >= *min && count <= *max);
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed: pass,
                detail: format!(
                    "tool_result_class_count[{class}]={}, expected {min}..={max}",
                    count.map_or_else(|| "unknown".to_string(), |count| count.to_string())
                ),
                full_detail: None,
                score: None,
            }
        }
        Criterion::ExitCode { code } => {
            let pass = outcome.exit_code == *code;
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed: pass,
                detail: format!("exit_code {} (expected {})", outcome.exit_code, code),
                full_detail: None,
                score: None,
            }
        }
        Criterion::ToolsCountBetween { min, max } => {
            let n = outcome.observed_tool_calls();
            let pass = n >= *min && n <= *max;
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed: pass,
                detail: format!(
                    "total_tool_calls={n}, expected {min}..={max} (terminal={}, step_events={})",
                    outcome.tool_calls_count, outcome.total_tool_calls
                ),
                full_detail: None,
                score: None,
            }
        }
        Criterion::StderrMatches { pattern } => {
            // Multi-line mode so `^` / `$` anchor at line boundaries —
            // stderr is almost always a log stream, and users write
            // patterns like `^\[diagnostic\]` expecting per-line match.
            match Regex::new(&format!("(?m){pattern}")) {
                Ok(re) => {
                    let hit = re.is_match(&outcome.stderr);
                    CriterionResult {
                        criterion: c.clone(),
                        severity: criterion_severity(c),
                        passed: hit,
                        detail: if hit {
                            format!("stderr matches /{pattern}/")
                        } else {
                            format!(
                                "stderr does NOT match /{pattern}/ (stderr len={})",
                                outcome.stderr.len()
                            )
                        },
                        full_detail: None,
                        score: None,
                    }
                }
                Err(e) => CriterionResult {
                    criterion: c.clone(),
                    severity: criterion_severity(c),
                    passed: false,
                    detail: format!("invalid regex /{pattern}/: {e}"),
                    full_detail: None,
                    score: None,
                },
            }
        }
        Criterion::TextContains { needle } => {
            let hit = outcome.text.contains(needle);
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed: hit,
                detail: if hit {
                    format!("text contains {needle:?}")
                } else {
                    format!(
                        "text does NOT contain {needle:?} (text len={})",
                        outcome.text.len()
                    )
                },
                full_detail: None,
                score: None,
            }
        }
        Criterion::TextNotContains { needle } => {
            let hit = outcome.text.contains(needle);
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed: !hit,
                detail: if hit {
                    format!("text unexpectedly contains {needle:?}")
                } else {
                    format!("text does not contain {needle:?}")
                },
                full_detail: None,
                score: None,
            }
        }
        Criterion::TextEquals { expected } => {
            let actual = outcome.text.trim();
            let expected = expected.trim();
            let passed = actual == expected;
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed,
                detail: if passed {
                    format!("text exactly matches {expected:?}")
                } else {
                    format!("text did not exactly match {expected:?}; got {actual:?}")
                },
                full_detail: None,
                score: None,
            }
        }
        Criterion::TextJsonValue { path, equals } => {
            let result = parse_complete_text_json(outcome).and_then(|document| {
                document
                    .pointer(path)
                    .ok_or_else(|| format!("JSON pointer {path:?} is absent"))
                    .and_then(|actual| {
                        if actual == equals {
                            Ok(())
                        } else {
                            Err(format!(
                                "JSON pointer {path:?} did not equal its expected value"
                            ))
                        }
                    })
            });
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed: result.is_ok(),
                detail: result.map_or_else(|error| error, |_| format!("JSON {path:?} matched")),
                full_detail: None,
                score: None,
            }
        }
        Criterion::TextJsonArrayCount { path, min, max } => {
            let result = parse_complete_text_json(outcome).and_then(|document| {
                let count = u32::try_from(required_json_array(&document, path, "array")?.len())
                    .map_err(|_| format!("JSON array {path:?} is too large to count"))?;
                if (*min..=*max).contains(&count) {
                    Ok(count)
                } else {
                    Err(format!(
                        "JSON array {path:?} has {count} items, expected {min}..={max}"
                    ))
                }
            });
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed: result.is_ok(),
                detail: result.map_or_else(
                    |error| error,
                    |count| format!("JSON array {path:?} has {count} items"),
                ),
                full_detail: None,
                score: None,
            }
        }
        Criterion::TextJsonPathAbsent { path } => {
            let result = parse_complete_text_json(outcome).and_then(|document| {
                if document.pointer(path).is_none() {
                    Ok(())
                } else {
                    Err(format!("JSON pointer {path:?} is unexpectedly present"))
                }
            });
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed: result.is_ok(),
                detail: result.map_or_else(|error| error, |_| format!("JSON {path:?} is absent")),
                full_detail: None,
                score: None,
            }
        }
        Criterion::TextJsonDag {
            nodes_path,
            node_id_path,
            node_required_string_paths,
            existing_node_ids,
            edges_path,
            predecessor_path,
            successor_path,
        } => {
            let result = parse_complete_text_json(outcome).and_then(|document| {
                validate_text_json_dag(
                    &document,
                    nodes_path,
                    node_id_path,
                    node_required_string_paths,
                    existing_node_ids,
                    [edges_path, predecessor_path, successor_path],
                )
            });
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed: result.is_ok(),
                detail: result.map_or_else(
                    |error| format!("JSON DAG invalid: {error}"),
                    |(nodes, edges)| format!("JSON DAG is acyclic ({nodes} nodes, {edges} edges)"),
                ),
                full_detail: None,
                score: None,
            }
        }
        Criterion::AnyOf { criteria } => {
            let mut nested = Vec::new();
            let mut passed = false;
            for criterion in criteria {
                let result = evaluate_one_with_primary_cache(
                    criterion,
                    outcome,
                    session,
                    primary_cache,
                    executions,
                );
                passed = result.passed;
                nested.push(result);
                if passed {
                    break;
                }
            }
            let detail = nested
                .iter()
                .enumerate()
                .map(|(idx, result)| {
                    format!(
                        "#{idx}:{}:{}",
                        if result.passed { "pass" } else { "fail" },
                        result.detail
                    )
                })
                .collect::<Vec<_>>()
                .join("; ");
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed,
                detail: if passed {
                    format!("any_of passed ({detail})")
                } else {
                    format!("any_of failed ({detail})")
                },
                full_detail: (!passed)
                    .then(|| serde_json::to_string(&nested).expect("evaluated criteria serialize")),
                score: None,
            }
        }
        Criterion::AllOf { criteria } => {
            let mut nested = Vec::new();
            let mut passed = true;
            for criterion in criteria {
                let result = evaluate_one_with_primary_cache(
                    criterion,
                    outcome,
                    session,
                    primary_cache,
                    executions,
                );
                passed = result.passed;
                nested.push(result);
                if !passed {
                    break;
                }
            }
            let detail = nested
                .iter()
                .enumerate()
                .map(|(idx, result)| {
                    format!(
                        "#{idx}:{}:{}",
                        if result.passed { "pass" } else { "fail" },
                        result.detail
                    )
                })
                .collect::<Vec<_>>()
                .join("; ");
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed,
                detail: if passed {
                    format!("all_of passed ({detail})")
                } else {
                    format!("all_of failed ({detail})")
                },
                full_detail: (!passed)
                    .then(|| serde_json::to_string(&nested).expect("evaluated criteria serialize")),
                score: None,
            }
        }
        Criterion::SessionEventCount {
            event_type,
            min,
            max,
            json_match,
            optional,
        } => {
            let Some(sess) = session else {
                // Session unavailable. Default (strict): FAIL with
                // an actionable detail so the reviewer knows the
                // criterion was requested but couldn't run. Setting
                // `optional: true` opts into skip-pass.
                let passed = *optional;
                let detail = if *optional {
                    format!(
                        "session_event_count {event_type} skipped (optional + no session capture)"
                    )
                } else {
                    format!(
                        "session_event_count {event_type} FAILED: no session \
                         loaded (enable debug_log: true in the case or \
                         --capture-session on the CLI; set optional: true on \
                         the criterion to skip-pass instead)"
                    )
                };
                return CriterionResult {
                    criterion: c.clone(),
                    severity: criterion_severity(c),
                    passed,
                    detail,
                    full_detail: None,
                    score: if passed { Some(1.0) } else { Some(0.0) },
                };
            };
            let matching_events = sess
                .events
                .iter()
                .filter(|event| event.event_type == *event_type)
                .filter(|event| {
                    json_match.as_ref().is_none_or(|predicate| {
                        event.raw.pointer(&predicate.path) == Some(&predicate.equals)
                    })
                })
                .filter(|event| {
                    let Some(link) = json_match
                        .as_ref()
                        .and_then(|predicate| predicate.same_run_as.as_ref())
                    else {
                        return true;
                    };
                    let Some(run_id) = event
                        .raw
                        .get("run_id")
                        .or_else(|| event.raw.pointer("/metadata/run_id"))
                        .and_then(serde_json::Value::as_str)
                    else {
                        return false;
                    };
                    if run_id.trim().is_empty() {
                        return false;
                    }
                    sess.events.iter().any(|related| {
                        related.event_type == link.event_type
                            && related
                                .raw
                                .pointer(&link.run_id_path)
                                .and_then(serde_json::Value::as_str)
                                .is_some_and(|related_id| {
                                    !related_id.trim().is_empty()
                                        && related_id == run_id
                                        && link.related_match.as_ref().is_none_or(|predicate| {
                                            related.raw.pointer(&predicate.path)
                                                == Some(&predicate.equals)
                                        })
                                })
                    })
                })
                .collect::<Vec<_>>();
            let n = matching_events.len();
            let unique_count = json_match
                .as_ref()
                .and_then(|predicate| predicate.unique_by.as_ref())
                .map(|path| {
                    matching_events
                        .iter()
                        .filter_map(|event| {
                            event.raw.pointer(path).and_then(serde_json::Value::as_str)
                        })
                        .filter(|value| !value.trim().is_empty())
                        .collect::<std::collections::HashSet<_>>()
                        .len()
                });
            let pass = n as u32 >= *min
                && max.is_none_or(|max| n as u32 <= max)
                && unique_count.is_none_or(|unique_count| unique_count == n);
            let predicate = json_match.as_ref().map_or_else(String::new, |predicate| {
                let unique_by = predicate
                    .unique_by
                    .as_ref()
                    .map_or_else(String::new, |path| {
                        format!(
                            ", unique_by={path} distinct={}",
                            unique_count.unwrap_or_default()
                        )
                    });
                let run_link = predicate
                    .same_run_as
                    .as_ref()
                    .map_or_else(String::new, |link| {
                        format!(", same_run_as={}", link.event_type)
                    });
                format!(
                    ", {}={}{}{}",
                    predicate.path, predicate.equals, unique_by, run_link
                )
            });
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed: pass,
                detail: format!(
                    "session events type={event_type}{predicate} count={n} (expected {min}..={})",
                    max.map_or("unbounded".to_string(), |max| max.to_string())
                ),
                full_detail: None,
                score: if pass { Some(1.0) } else { Some(0.0) },
            }
        }
        Criterion::ExecutionToolCount { .. }
        | Criterion::ExecutionToolSequence { .. }
        | Criterion::ExecutionChildCount { .. }
        | Criterion::ExecutionChildResultsAdopted { .. } => {
            let proof = execution_contract_proof(c, outcome, session);
            CriterionResult {
                criterion: c.clone(),
                severity: CriterionSeverity::Hard,
                passed: proof.as_ref().is_ok_and(|(passed, _)| *passed),
                detail: match &proof {
                    Ok((passed, diagnostic)) => {
                        format!("complete Server execution contract proven={passed}; {diagnostic}")
                    }
                    Err(reason) => format!("Server verification unavailable: {reason}"),
                },
                full_detail: proof
                    .as_ref()
                    .err()
                    .map(|reason| reason.diagnostic().to_string()),
                score: None,
            }
        }
        Criterion::SessionChildResultAdopted {
            expected_result,
            spawn_match,
            allow_get_result,
        } => {
            let Some(session) = session else {
                return missing_required_session(c, "session_child_result_adopted");
            };
            let passed = child_result_adoption_proven(
                session,
                expected_result.as_deref(),
                spawn_match.as_ref(),
                *allow_get_result,
            );
            CriterionResult {
                criterion: c.clone(),
                severity: CriterionSeverity::Hard,
                passed,
                detail: if !passed
                    && expected_result.is_some()
                    && (1..=4096).contains(&outcome.text.len())
                    && child_result_adoption_proven(
                        session,
                        Some(&outcome.text),
                        spawn_match.as_ref(),
                        *allow_get_result,
                    ) {
                    format!(
                        "actual child result proven via parent adoption{}; expected result differs (expected_sha256={:x}, observed_sha256={:x})",
                        if *allow_get_result {
                            " or exact parent get_result"
                        } else {
                            ""
                        },
                        Sha256::digest(expected_result.as_deref().unwrap_or_default().as_bytes()),
                        Sha256::digest(outcome.text.as_bytes()),
                    )
                } else if *allow_get_result {
                    format!(
                        "expected completed child result through parent adoption or exact parent get_result: {passed}"
                    )
                } else if passed {
                    "same child result adopted by its parent before finalization".into()
                } else {
                    "expected-result adoption not proven: missing or mismatched child identity, result hash, parent adoption, or later finalization".into()
                },
                full_detail: None,
                score: Some(if passed { 1.0 } else { 0.0 }),
            }
        }
        Criterion::SessionSubsystemHealthy { settled_subsystem } => {
            let Some(capture) = session else {
                return missing_required_session(c, "session_subsystem_healthy");
            };
            if capture.skipped_lines > 0
                || capture.dropped_lines > 0
                || capture.has_integrity_errors()
            {
                return CriterionResult {
                    criterion: c.clone(),
                    severity: criterion_severity(c),
                    passed: false,
                    detail: format!(
                        "session health evidence incomplete (malformed={}, dropped={}, integrity_errors={})",
                        capture.skipped_lines, capture.dropped_lines, capture.integrity_errors
                    ),
                    full_detail: None,
                    score: None,
                };
            }
            let Some(latest_turn) = capture.latest_canonical_turn() else {
                return CriterionResult {
                    criterion: c.clone(),
                    severity: criterion_severity(c),
                    passed: false,
                    detail: "session health evidence has no canonical turn".into(),
                    full_detail: None,
                    score: None,
                };
            };
            if let Some(expected) = settled_subsystem
                && !capture.subsystem_settled_for_latest_turn(expected)
            {
                return CriterionResult {
                    criterion: c.clone(),
                    severity: criterion_severity(c),
                    passed: false,
                    detail: format!("asynchronous subsystem evidence did not settle: {expected}"),
                    full_detail: None,
                    score: None,
                };
            }

            let unhealthy = capture
                .events
                .iter()
                .filter(|event| {
                    event.raw.get("turn").and_then(|value| value.as_u64()) == Some(latest_turn)
                })
                .find_map(|event| match event.event_type.as_str() {
                    "subsystem_diagnostic" => {
                        let metadata = event.raw.get("metadata");
                        Some(format!(
                            "{}.{}: {} ({})",
                            metadata
                                .and_then(|value| value.get("subsystem"))
                                .and_then(|value| value.as_str())
                                .unwrap_or("unknown"),
                            metadata
                                .and_then(|value| value.get("operation"))
                                .and_then(|value| value.as_str())
                                .unwrap_or("unknown"),
                            metadata
                                .and_then(|value| value.get("code"))
                                .and_then(|value| value.as_str())
                                .unwrap_or("invalid_event"),
                            metadata
                                .and_then(|value| value.get("severity"))
                                .and_then(|value| value.as_str())
                                .unwrap_or("invalid")
                        ))
                    }
                    _ => None,
                });
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed: unhealthy.is_none(),
                detail: unhealthy.map_or_else(
                    || "no durable asynchronous subsystem failures or degradation".into(),
                    |diagnostic| format!("asynchronous subsystem unhealthy: {diagnostic}"),
                ),
                full_detail: None,
                score: None,
            }
        }
        Criterion::JournalToolCalled { name, optional } => {
            let Some(sess) = session else {
                let passed = *optional;
                let detail = if *optional {
                    format!("journal_tool_called {name} skipped (optional + no session capture)")
                } else {
                    format!(
                        "journal_tool_called {name} FAILED: no session loaded \
                         (enable debug_log: true / --capture-session; or set \
                         optional: true on the criterion to skip-pass)"
                    )
                };
                return CriterionResult {
                    criterion: c.clone(),
                    severity: criterion_severity(c),
                    passed,
                    detail,
                    full_detail: None,
                    score: if passed { Some(1.0) } else { Some(0.0) },
                };
            };
            let tools = sess.tools_invoked();
            let hit = tools.iter().any(|t| t == name);
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed: hit,
                detail: if hit {
                    format!("journal tool {name} was invoked")
                } else {
                    format!("journal tool {name} NOT invoked (journal tools: {tools:?})")
                },
                full_detail: None,
                score: None,
            }
        }
        Criterion::JournalChildToolCallCount {
            parent,
            child,
            min,
            max,
            min_distinct_child_runs,
        } => {
            let Some(session) = session else {
                return missing_required_session(c, "journal_child_tool_call_count");
            };
            let calls_by_run = session.causal_child_tool_calls_by_run(parent, child);
            let count = calls_by_run.values().sum::<usize>() as u32;
            let distinct_runs = calls_by_run.len() as u32;
            let passed =
                count >= *min && count <= *max && distinct_runs >= *min_distinct_child_runs;
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed,
                detail: format!(
                    "causal child tool {child} under {parent} count={count}, expected {min}..={max}; distinct child runs={distinct_runs}, expected >= {min_distinct_child_runs}; by run={calls_by_run:?}"
                ),
                full_detail: None,
                score: None,
            }
        }
        Criterion::JournalTurnToolHidden { name } => {
            let Some(session) = session else {
                return missing_required_session(c, "journal_turn_tool_hidden");
            };
            let (turns, exposed) = session.canonical_turn_tool_surface_count(name);
            let passed = turns > 0 && exposed == 0;
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed,
                detail: if turns == 0 {
                    "canonical turn evidence contains no persisted tool surface".to_string()
                } else {
                    format!(
                        "tool {name} exposed in {exposed}/{turns} canonical turn surfaces (expected 0/{turns})"
                    )
                },
                full_detail: None,
                score: None,
            }
        }
        Criterion::JournalToolCallCount {
            name,
            min,
            max,
            root_only,
            document,
            path,
            equals,
            ok,
        } => {
            let Some(session) = session else {
                return missing_required_session(c, "journal_tool_call_count");
            };
            if *root_only && outcome.run_id.is_none() {
                return CriterionResult {
                    criterion: c.clone(),
                    severity: criterion_severity(c),
                    passed: false,
                    detail: "root_only requires a captured root run_id".to_string(),
                    full_detail: None,
                    score: None,
                };
            }
            let calls = session.journal_tool_calls();
            if *root_only
                && calls
                    .iter()
                    .any(|call| call.name == *name && call.run_id.is_none())
            {
                return CriterionResult {
                    criterion: c.clone(),
                    severity: criterion_severity(c),
                    passed: false,
                    detail: format!("root-only tool {name} has a call with unknown run_id"),
                    full_detail: None,
                    score: None,
                };
            }
            let mut considered = 0;
            let mut outcome_matches = 0;
            let mut missing = 0;
            let mut type_mismatch = 0;
            let mut value_mismatch = 0;
            let count = calls
                .iter()
                .filter(|call| {
                    if *root_only && call.run_id.as_deref() != outcome.run_id.as_deref() {
                        return false;
                    }
                    if call.name != *name {
                        return false;
                    }
                    considered += 1;
                    if ok.is_some_and(|expected| call.ok != Some(expected)) {
                        return false;
                    }
                    outcome_matches += 1;
                    let (Some(document), Some(path), Some(equals)) =
                        (document, path.as_deref(), equals)
                    else {
                        return true;
                    };
                    let actual = journal_tool_document(call, *document)
                        .and_then(|value| value.pointer(path));
                    match actual {
                        None => missing += 1,
                        Some(value) if value == equals => return true,
                        Some(value)
                            if std::mem::discriminant(value) != std::mem::discriminant(equals) =>
                        {
                            type_mismatch += 1;
                        }
                        Some(_) => value_mismatch += 1,
                    }
                    false
                })
                .count() as u32;
            let passed = count >= *min && count <= *max;
            let outcome_filter = ok.map_or_else(String::new, |value| format!(" ok={value}"));
            let predicate = match (document, path, equals) {
                (Some(document), Some(path), Some(equals)) => {
                    format!(" filtered by {document:?} {path:?} == {equals}")
                }
                _ => String::new(),
            };
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed,
                detail: format!(
                    "journal tool {name}{outcome_filter}{predicate}{} full-call count={count}, expected {min}..={max}",
                    if *root_only { " root-only" } else { "" }
                ),
                full_detail: Some(
                    serde_json::to_string(&JournalDiagnostic::Count {
                        min: *min,
                        max: *max,
                        actual: count,
                        considered,
                        outcome_matches,
                        missing,
                        type_mismatch,
                        value_mismatch,
                    })
                    .expect("numeric journal count diagnostic"),
                ),
                score: None,
            }
        }
        Criterion::JournalToolOutcomeCount { name, ok, min, max } => {
            let Some(session) = session else {
                return missing_required_session(c, "journal_tool_outcome_count");
            };
            let count = session.journal_tool_outcome_count(name, *ok) as u32;
            let passed = count >= *min && count <= *max;
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed,
                detail: format!(
                    "journal tool {name} ok={ok} full-call count={count}, expected {min}..={max}"
                ),
                full_detail: None,
                score: None,
            }
        }
        Criterion::JournalToolSuccessRatio {
            min,
            min_calls,
            allowed_failures,
        } => {
            let Some(session) = session else {
                return missing_required_session(c, "journal_tool_success_ratio");
            };
            let calls = session.journal_tool_calls();
            let terminal = calls.iter().filter(|call| call.ok.is_some()).count() as u32;
            let succeeded = calls.iter().filter(|call| call.ok == Some(true)).count() as u32;
            let raw_ratio = if terminal == 0 {
                0.0
            } else {
                f64::from(succeeded) / f64::from(terminal)
            };
            let failures = terminal.saturating_sub(succeeded);
            let unexpected_failures = failures.saturating_sub(*allowed_failures);
            let adjusted_terminal = succeeded.saturating_add(unexpected_failures);
            let adjusted_ratio = if adjusted_terminal == 0 {
                0.0
            } else {
                f64::from(succeeded) / f64::from(adjusted_terminal)
            };
            let passed = terminal >= *min_calls && adjusted_ratio >= *min;
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed,
                detail: format!(
                    "journal tool success raw={succeeded}/{terminal} ({raw_ratio:.1}%), adjusted={succeeded}/{adjusted_terminal} ({adjusted_ratio:.1}%) with allowed_failures={allowed_failures}; expected calls>={min_calls} and adjusted ratio>={min:.1}%",
                    raw_ratio = raw_ratio * 100.0,
                    adjusted_ratio = adjusted_ratio * 100.0,
                    min = min * 100.0,
                ),
                full_detail: Some(
                    serde_json::to_string(&JournalDiagnostic::Ratio {
                        min: *min,
                        min_calls: *min_calls,
                        allowed_failures: *allowed_failures,
                        terminal,
                        succeeded,
                        failed: failures,
                        pending: calls.len() as u32 - terminal,
                        adjusted_terminal,
                    })
                    .expect("numeric journal ratio diagnostic"),
                ),
                score: None,
            }
        }
        Criterion::JournalToolJson {
            name,
            document,
            path,
            equals,
            where_match,
            allow_missing,
        } => {
            let Some(session) = session else {
                return missing_required_session(c, "journal_tool_json");
            };
            let calls = session.journal_tool_calls();
            let passed = calls.iter().filter(|call| call.name == *name).any(|call| {
                let value = journal_tool_document(call, *document);
                if let Some(predicate) = where_match
                    && !predicate.matches(
                        journal_tool_document(call, predicate.document)
                            .and_then(|value| value.pointer(&predicate.path)),
                    )
                {
                    return false;
                }
                let actual = value.and_then(|value| value.pointer(path));
                actual == Some(equals)
                    || (*allow_missing
                        && equals.is_null()
                        && actual.is_none()
                        && value.is_some_and(|value| {
                            journal_tool_missing_optional_property(value, path)
                        }))
            });
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed,
                detail: format!(
                    "journal tool {name} {document:?} pointer {path:?} {} expected {}{}",
                    if passed { "matched" } else { "did not match" },
                    equals,
                    if *allow_missing && equals.is_null() {
                        " (missing also accepted)"
                    } else {
                        ""
                    },
                ),
                full_detail: None,
                score: None,
            }
        }
        Criterion::JournalToolJsonContains {
            name,
            document,
            path,
            contains,
            ok,
        } => {
            let Some(session) = session else {
                return missing_required_session(c, "journal_tool_json_contains");
            };
            let calls = session.journal_tool_calls();
            let passed = calls.iter().filter(|call| call.name == *name).any(|call| {
                if ok.is_some_and(|expected| call.executed_outcome() != Some(expected)) {
                    return false;
                }
                let value = journal_tool_document(call, *document);
                value
                    .and_then(|value| value.pointer(path))
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|text| text.contains(contains))
            });
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed,
                detail: format!(
                    "journal tool {name} {document:?} pointer {path:?} {} substring {:?}",
                    if passed {
                        "contained"
                    } else {
                        "did not contain"
                    },
                    contains
                ),
                full_detail: None,
                score: None,
            }
        }
        Criterion::JournalToolSequence { tools } => {
            let Some(session) = session else {
                return missing_required_session(c, "journal_tool_sequence");
            };
            let calls = session.journal_tool_calls();
            let mut calls = calls.iter();
            let mut matched = 0usize;
            for expected in tools {
                if calls.any(|call| call.name == *expected) {
                    matched += 1;
                }
            }
            let passed = matched == tools.len();
            let actual = session
                .journal_tool_calls()
                .into_iter()
                .map(|call| call.name)
                .collect::<Vec<_>>();
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed,
                detail: if passed {
                    format!("journal tool sequence {tools:?} found")
                } else {
                    format!(
                        "journal tool sequence {tools:?} NOT found (matched {matched}/{}, actual: {actual:?})",
                        tools.len()
                    )
                },
                full_detail: None,
                score: None,
            }
        }
        Criterion::JournalToolPrecedence {
            predecessor,
            successor,
        } => {
            let Some(session) = session else {
                return missing_required_session(c, "journal_tool_precedence");
            };
            let calls = session.journal_tool_calls();
            let mut saw_predecessor = false;
            let mut successor_count = 0usize;
            let mut first_violation = None;
            for call in &calls {
                if call.name == *predecessor {
                    saw_predecessor = true;
                }
                if call.name == *successor {
                    successor_count += 1;
                    if !saw_predecessor {
                        first_violation =
                            Some(call.call_id.clone().unwrap_or_else(|| "<no-id>".into()));
                        break;
                    }
                }
            }
            let passed = successor_count > 0 && first_violation.is_none();
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed,
                detail: if let Some(call_id) = first_violation {
                    format!(
                        "journal precedence FAILED: {successor} call {call_id} occurred before {predecessor}"
                    )
                } else if successor_count == 0 {
                    format!(
                        "journal precedence FAILED: expected at least one {successor} after {predecessor}, but no {successor} call was recorded"
                    )
                } else {
                    format!(
                        "journal precedence satisfied: {successor_count} {successor} call(s) followed {predecessor}"
                    )
                },
                full_detail: None,
                score: None,
            }
        }
        Criterion::JournalWorkItemExecutionFromStart { min_distinct_items } => {
            let Some(session) = session else {
                return missing_required_session(c, "journal_work_item_execution_from_start");
            };

            let mut runnable_items = std::collections::HashSet::new();
            let mut declared_task_refs = std::collections::HashSet::new();
            let mut checked_executions = 0usize;
            let mut owned_items = std::collections::HashSet::new();
            let mut pending_assignment: Option<(String, u64)> = None;
            // This fold is the durable Work lifecycle oracle.  Do not infer
            // capability reachability from a provider's physical tool list:
            // ordinary execution tools and deferred settlement discovery are
            // separate contracts.  A missing settlement is caught below by
            // the exact assignment identity; deferred discovery is asserted
            // independently by the case when it is part of the contract.
            let mut first_failure = None;
            for call in session.journal_tool_calls() {
                if call.name == "start_work"
                    && call.ok != Some(false)
                    && call
                        .result
                        .as_ref()
                        .and_then(|result| result.get("status"))
                        .and_then(serde_json::Value::as_str)
                        == Some("started")
                {
                    let Some(items) = call
                        .result
                        .as_ref()
                        .and_then(|result| result.get("declared_tasks"))
                        .and_then(serde_json::Value::as_array)
                    else {
                        first_failure.get_or_insert_with(|| {
                            "start_work omitted its server-issued declared task identities"
                                .to_string()
                        });
                        continue;
                    };
                    if items.is_empty() {
                        first_failure.get_or_insert_with(|| {
                            "start_work reported success with no declared tasks".to_string()
                        });
                        continue;
                    }
                    for item in items {
                        let declared = item.get("item_id").and_then(serde_json::Value::as_str).zip(
                            item.get("item_revision")
                                .and_then(serde_json::Value::as_u64),
                        );
                        match declared {
                            Some((item_id, revision)) => {
                                declared_task_refs.insert((item_id.to_string(), revision));
                            }
                            None => {
                                first_failure.get_or_insert_with(|| {
                                    "start_work declared a task without its exact server-issued identity"
                                        .to_string()
                                });
                            }
                        }
                    }
                    if let Some(items) = call
                        .result
                        .as_ref()
                        .and_then(|result| result.get("runnable_items"))
                        .and_then(serde_json::Value::as_array)
                    {
                        for item in items {
                            let Some(item_id) =
                                item.get("item_id").and_then(serde_json::Value::as_str)
                            else {
                                continue;
                            };
                            let Some(item_revision) = item
                                .get("item_revision")
                                .and_then(serde_json::Value::as_u64)
                            else {
                                continue;
                            };
                            let item = (item_id.to_string(), item_revision);
                            if !declared_task_refs.contains(&item) {
                                first_failure.get_or_insert_with(|| {
                                    format!(
                                        "start_work marked undeclared WorkItem {item_id}@{item_revision} runnable"
                                    )
                                });
                            } else {
                                runnable_items.insert(item);
                            }
                        }
                    }
                    if let Some(initial_task) = call
                        .result
                        .as_ref()
                        .and_then(|result| result.get("initial_task"))
                        .filter(|task| {
                            task.get("status").and_then(serde_json::Value::as_str)
                                == Some("assigned")
                        })
                    {
                        checked_executions += 1;
                        let assignment = initial_task
                            .get("item_id")
                            .and_then(serde_json::Value::as_str)
                            .zip(
                                initial_task
                                    .get("item_revision")
                                    .and_then(serde_json::Value::as_u64),
                            );
                        match assignment {
                            Some((item_id, revision))
                                if runnable_items.contains(&(item_id.to_string(), revision))
                                    && pending_assignment.is_none() =>
                            {
                                pending_assignment = Some((item_id.to_string(), revision));
                            }
                            Some((item_id, revision)) => {
                                first_failure.get_or_insert_with(|| {
                                    format!(
                                        "initial assignment selected {item_id}@{revision}, not an initially runnable WorkItem"
                                    )
                                });
                            }
                            None => {
                                first_failure.get_or_insert_with(|| {
                                    "start_work initial assignment omitted its exact WorkItem identity"
                                        .to_string()
                                });
                            }
                        }
                    }
                    continue;
                }

                if call.ok == Some(false) {
                    continue;
                }
                let status = call
                    .result
                    .as_ref()
                    .and_then(|result| result.get("status"))
                    .and_then(serde_json::Value::as_str);
                if call.name == "run_next_work_item" && status == Some("assigned") {
                    checked_executions += 1;
                    let assignment = call.result.as_ref().and_then(|result| {
                        Some((
                            result.get("item_id")?.as_str()?.to_string(),
                            result.get("item_revision")?.as_u64()?,
                        ))
                    });
                    let Some(assignment) = assignment else {
                        first_failure.get_or_insert_with(|| {
                            format!(
                                "run_next_work_item {} has no server-selected Work item identity",
                                call.call_id.as_deref().unwrap_or("<no-id>")
                            )
                        });
                        continue;
                    };
                    if let Some(active) = pending_assignment.as_ref() {
                        if active == &assignment {
                            // `run_next_work_item` is an idempotent recovery surface. The
                            // server may return the exact active assignment again when the
                            // coordinator lost or ignored its earlier receipt; this does not
                            // create a second execution and must not be projected as one.
                            continue;
                        }
                        first_failure.get_or_insert_with(|| {
                            format!(
                                "WorkItem {}@{} was assigned while {}@{} was still active",
                                assignment.0, assignment.1, active.0, active.1
                            )
                        });
                        continue;
                    }
                    if !declared_task_refs.contains(&assignment) {
                        first_failure.get_or_insert_with(|| {
                            format!(
                                "assignment selected undeclared WorkItem {}@{}",
                                assignment.0, assignment.1
                            )
                        });
                        continue;
                    }
                    if owned_items.is_empty() && !runnable_items.contains(&assignment) {
                        first_failure.get_or_insert_with(|| {
                            format!(
                                "first assignment selected {}@{}, not an initially runnable WorkItem",
                                assignment.0, assignment.1
                            )
                        });
                        continue;
                    }
                    pending_assignment = Some(assignment);
                    continue;
                }
                if call.name != "settle_work_item" || status != Some("recorded") {
                    continue;
                }
                let settlement = call.result.as_ref().and_then(|result| {
                    Some((
                        result.get("item_id")?.as_str()?.to_string(),
                        result.get("item_revision")?.as_u64()?,
                    ))
                });
                match (pending_assignment.take(), settlement) {
                    (Some(assigned), Some(settled)) if assigned == settled => {
                        owned_items.insert(settled);
                    }
                    (Some(assigned), Some(settled)) => {
                        first_failure.get_or_insert_with(|| {
                            format!(
                                "settlement for {}@{} does not match active assignment {}@{}",
                                settled.0, settled.1, assigned.0, assigned.1
                            )
                        });
                    }
                    (Some(_), None) => {
                        first_failure.get_or_insert_with(|| {
                            "settle_work_item omitted its exact WorkItem identity".to_string()
                        });
                    }
                    (None, _) => {
                        first_failure.get_or_insert_with(|| {
                            "settle_work_item recorded without a preceding active assignment"
                                .to_string()
                        });
                    }
                }
                if let Some(next_task) = call
                    .result
                    .as_ref()
                    .and_then(|result| result.get("next_task"))
                    .filter(|next| {
                        next.get("status").and_then(serde_json::Value::as_str) == Some("assigned")
                    })
                {
                    checked_executions += 1;
                    let assignment = next_task
                        .get("item_id")
                        .and_then(serde_json::Value::as_str)
                        .zip(
                            next_task
                                .get("item_revision")
                                .and_then(serde_json::Value::as_u64),
                        );
                    match assignment {
                        Some((item_id, revision))
                            if pending_assignment.is_none()
                                && declared_task_refs
                                    .contains(&(item_id.to_string(), revision)) =>
                        {
                            pending_assignment = Some((item_id.to_string(), revision));
                        }
                        Some((item_id, revision))
                            if !declared_task_refs.contains(&(item_id.to_string(), revision)) =>
                        {
                            first_failure.get_or_insert_with(|| {
                                format!(
                                    "settlement advanced to undeclared WorkItem {item_id}@{revision}"
                                )
                            });
                        }
                        Some(_) => {
                            first_failure.get_or_insert_with(|| {
                                "settlement advanced while another WorkItem assignment was active"
                                    .to_string()
                            });
                        }
                        None => {
                            first_failure.get_or_insert_with(|| {
                                "settlement successor omitted its exact WorkItem identity"
                                    .to_string()
                            });
                        }
                    }
                }
            }
            if let Some((item_id, revision)) = pending_assignment {
                first_failure.get_or_insert_with(|| {
                    format!("WorkItem {item_id}@{revision} was assigned but never settled")
                });
            }

            let passed = first_failure.is_none() && owned_items.len() >= *min_distinct_items;
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed,
                detail: if let Some(failure) = first_failure {
                    failure
                } else if owned_items.len() >= *min_distinct_items {
                    format!(
                        "{} distinct server-selected WorkItems were assigned and exactly settled",
                        owned_items.len()
                    )
                } else {
                    if runnable_items.is_empty() {
                        "no successful start_work runnable-item receipt was recorded".into()
                    } else if checked_executions == 0 {
                        "no server-selected WorkItem assignment was recorded".into()
                    } else {
                        format!(
                            "only {} distinct runnable WorkItems were executed; expected at least {min_distinct_items}",
                            owned_items.len()
                        )
                    }
                },
                full_detail: None,
                score: None,
            }
        }
        Criterion::JournalWorkReplacementLifecycle {
            initial_items,
            cancelled_items,
            added_items,
            delivered_items,
            cancellation_after_deliveries,
            added_execution_after_initial_deliveries,
            require_added_at_start,
            require_added_before_execution,
            require_cancel_before_execution,
            require_board_before_execution,
        } => {
            let Some(session) = session else {
                return missing_required_session(c, "journal_work_replacement_lifecycle");
            };
            let result = work_replacement::verify(
                session,
                *initial_items,
                *cancelled_items,
                *added_items,
                *delivered_items,
                work_replacement::Timing {
                    cancellation_after_deliveries: *cancellation_after_deliveries,
                    added_execution_after_initial_deliveries:
                        *added_execution_after_initial_deliveries,
                    require_added_at_start: *require_added_at_start,
                    require_added_before_execution: *require_added_before_execution,
                    require_cancel_before_execution: *require_cancel_before_execution,
                    require_board_before_execution: *require_board_before_execution,
                },
            );
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed: result.is_ok(),
                detail: result.unwrap_or_else(|error| error),
                full_detail: None,
                score: None,
            }
        }
        Criterion::JournalWorkGraphPatch {
            require_addition,
            require_active_revision,
            require_retired_revision,
            require_cancelled_revision,
            require_superseded_revision,
            require_dependency_change,
            require_atomic_retire_and_add,
        } => {
            let Some(session) = session else {
                return missing_required_session(c, "journal_work_graph_patch");
            };

            let mut work_established = false;
            let mut accepted_mutation_evidence = 0usize;
            let mut accepted_addition = false;
            let mut accepted_active_revision = false;
            let mut accepted_retired_revision = false;
            let mut accepted_cancelled_revision = false;
            let mut accepted_superseded_revision = false;
            let mut accepted_dependency_change = false;
            let mut accepted_atomic_retire_and_add = false;
            let mut integrity_failure = false;
            let mut first_failure = None;
            let mut declared_tasks = std::collections::HashMap::<String, u64>::new();
            let mut work_id = None::<String>;
            let mut initial_graph_revision = None::<u64>;
            let mut deferred_successor_ids = std::collections::HashSet::<String>::new();
            for call in session.journal_tool_calls() {
                if call.name == "start_work"
                    && call.ok != Some(false)
                    && call
                        .result
                        .as_ref()
                        .and_then(|result| result.get("status"))
                        .and_then(serde_json::Value::as_str)
                        == Some("started")
                {
                    work_established = true;
                    let Some(result) = call.result.as_ref() else {
                        continue;
                    };
                    work_id = result
                        .get("work_id")
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_owned);
                    initial_graph_revision = result
                        .pointer("/task_board_update/graph_revision")
                        .and_then(serde_json::Value::as_u64)
                        .or_else(|| {
                            result
                                .get("graph_revision")
                                .and_then(serde_json::Value::as_u64)
                        });
                    // Admission may durably apply user-declared mutations in
                    // the same transaction that establishes Work. Compare the
                    // typed declared base with the accepted snapshot instead
                    // of requiring a later `propose_work_plan` call.
                    declared_tasks = result
                        .get("declared_tasks")
                        .and_then(serde_json::Value::as_array)
                        .into_iter()
                        .flatten()
                        .filter_map(|task| {
                            Some((
                                task.get("item_id")?.as_str()?.to_owned(),
                                task.get("item_revision")?.as_u64()?,
                            ))
                        })
                        .collect();
                    if let Some(tasks) = result
                        .pointer("/task_board_update/tasks")
                        .and_then(serde_json::Value::as_array)
                    {
                        let evidence =
                            work_graph_snapshot_mutation_evidence(&declared_tasks, tasks);
                        record_work_graph_snapshot_evidence(
                            evidence,
                            &mut accepted_mutation_evidence,
                            &mut accepted_addition,
                            &mut accepted_active_revision,
                            &mut accepted_retired_revision,
                            &mut accepted_cancelled_revision,
                            &mut accepted_superseded_revision,
                            &mut accepted_atomic_retire_and_add,
                            *require_cancelled_revision,
                            *require_superseded_revision,
                        );
                    }
                    continue;
                }
                if call.name == "settle_work_item"
                    && call.ok != Some(false)
                    && let Some(result) = call.result.as_ref()
                    && result.get("status").and_then(serde_json::Value::as_str) == Some("recorded")
                    && result
                        .pointer("/settlement_transition/delivery_status")
                        .and_then(serde_json::Value::as_str)
                        == Some("delivered")
                    && let Some(item_id) = result
                        .pointer("/next_task/item_id")
                        .and_then(serde_json::Value::as_str)
                {
                    deferred_successor_ids.insert(item_id.to_owned());
                }
                // A settlement may itself publish a committed deferred
                // patch. Require the same Work and a newer graph revision,
                // just as for a later canonical inspection.
                if (call.name == "inspect_work_plan" || call.name == "settle_work_item")
                    && work_established
                    && call.ok != Some(false)
                {
                    let Some(result) = call.result.as_ref() else {
                        continue;
                    };
                    if call.name == "settle_work_item"
                        && result.get("status").and_then(serde_json::Value::as_str)
                            != Some("recorded")
                    {
                        continue;
                    }
                    let observed_work_id = result
                        .pointer(if call.name == "settle_work_item" {
                            "/task_board_update/work_id"
                        } else {
                            "/basis/work_id"
                        })
                        .and_then(serde_json::Value::as_str);
                    let same_work = work_id
                        .as_deref()
                        .zip(observed_work_id)
                        .is_some_and(|(expected, observed)| expected == observed);
                    let graph_revision = result
                        .pointer(if call.name == "settle_work_item" {
                            "/task_board_update/graph_revision"
                        } else {
                            "/basis/graph_revision"
                        })
                        .and_then(serde_json::Value::as_u64);
                    let is_post_establishment_snapshot = initial_graph_revision
                        .zip(graph_revision)
                        .is_some_and(|(initial, observed)| observed > initial);
                    let Some(tasks) = result
                        .pointer(if call.name == "settle_work_item" {
                            "/task_board_update/tasks"
                        } else {
                            "/items/entries"
                        })
                        .and_then(serde_json::Value::as_array)
                    else {
                        continue;
                    };
                    if !same_work || !is_post_establishment_snapshot {
                        continue;
                    }
                    let evidence = work_graph_snapshot_mutation_evidence(&declared_tasks, tasks);
                    if evidence.added_item_ids.is_empty()
                        && !evidence.active_revision
                        && !evidence.retired_revision
                    {
                        continue;
                    }
                    accepted_mutation_evidence += 1;
                    accepted_addition |= !evidence.added_item_ids.is_empty();
                    accepted_active_revision |= evidence.active_revision;
                    accepted_retired_revision |= evidence.retired_revision;
                    accepted_cancelled_revision |= evidence.cancelled_revision;
                    accepted_superseded_revision |= evidence.superseded_revision;
                    let deferred_successor_was_added = evidence
                        .added_item_ids
                        .iter()
                        .any(|item_id| deferred_successor_ids.contains(item_id));
                    let required_atomic_retirement = evidence.retired_revision
                        && (!*require_cancelled_revision || evidence.cancelled_revision)
                        && (!*require_superseded_revision || evidence.superseded_revision);
                    accepted_atomic_retire_and_add |= !evidence.added_item_ids.is_empty()
                        && required_atomic_retirement
                        && deferred_successor_was_added;
                    continue;
                }
                if call.name != "propose_work_plan" {
                    continue;
                }
                if !work_established {
                    integrity_failure = true;
                    first_failure.get_or_insert_with(|| {
                        "propose_work_plan was invoked before canonical Work was established"
                            .to_string()
                    });
                    continue;
                }
                if call.ok == Some(false)
                    || call
                        .result
                        .as_ref()
                        .and_then(|result| result.get("status"))
                        .and_then(serde_json::Value::as_str)
                        != Some("accepted")
                {
                    first_failure.get_or_insert_with(|| {
                        "a Work graph patch did not produce an accepted durable receipt".to_string()
                    });
                    continue;
                }
                let Some(arguments) = call.arguments.as_ref() else {
                    integrity_failure = true;
                    first_failure.get_or_insert_with(|| {
                        "an accepted Work graph patch omitted typed arguments".to_string()
                    });
                    continue;
                };
                let additions = arguments
                    .get("additions")
                    .and_then(serde_json::Value::as_array)
                    .is_some_and(|entries| !entries.is_empty());
                let revisions = arguments
                    .get("revisions")
                    .and_then(serde_json::Value::as_array);
                let active_revision = revisions.is_some_and(|entries| {
                    entries.iter().any(|entry| {
                        entry
                            .get("declaration_state")
                            .and_then(serde_json::Value::as_str)
                            == Some("active")
                    })
                });
                let retired_revision = revisions.is_some_and(|entries| {
                    entries.iter().any(|entry| {
                        matches!(
                            entry
                                .get("declaration_state")
                                .and_then(serde_json::Value::as_str),
                            Some("cancelled" | "superseded")
                        )
                    })
                });
                let cancelled_revision = revisions.is_some_and(|entries| {
                    entries.iter().any(|entry| {
                        entry
                            .get("declaration_state")
                            .and_then(serde_json::Value::as_str)
                            == Some("cancelled")
                    })
                });
                let superseded_revision = revisions.is_some_and(|entries| {
                    entries.iter().any(|entry| {
                        entry
                            .get("declaration_state")
                            .and_then(serde_json::Value::as_str)
                            == Some("superseded")
                    })
                });
                let dependency_change =
                    ["dependencies", "dependency_removals"].iter().any(|field| {
                        arguments
                            .get(*field)
                            .and_then(serde_json::Value::as_array)
                            .is_some_and(|entries| !entries.is_empty())
                    });
                accepted_mutation_evidence += 1;
                accepted_addition |= additions;
                accepted_active_revision |= active_revision;
                accepted_retired_revision |= retired_revision;
                accepted_cancelled_revision |= cancelled_revision;
                accepted_superseded_revision |= superseded_revision;
                accepted_dependency_change |= dependency_change;
                let required_atomic_retirement = retired_revision
                    && (!*require_cancelled_revision || cancelled_revision)
                    && (!*require_superseded_revision || superseded_revision);
                accepted_atomic_retire_and_add |= additions && required_atomic_retirement;
            }
            let missing = [
                (*require_addition && !accepted_addition).then_some("addition"),
                (*require_active_revision && !accepted_active_revision)
                    .then_some("active revision"),
                (*require_retired_revision && !accepted_retired_revision)
                    .then_some("retired revision"),
                (*require_cancelled_revision && !accepted_cancelled_revision)
                    .then_some("cancelled revision"),
                (*require_superseded_revision && !accepted_superseded_revision)
                    .then_some("superseded revision"),
                (*require_dependency_change && !accepted_dependency_change)
                    .then_some("dependency change"),
                (*require_atomic_retire_and_add && !accepted_atomic_retire_and_add)
                    .then_some("atomic retire-and-add proposal"),
            ]
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
            let passed = work_established
                && accepted_mutation_evidence > 0
                && missing.is_empty()
                && !integrity_failure;
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed,
                detail: if passed {
                    format!(
                        "{accepted_mutation_evidence} durable Work graph mutation evidence record(s) satisfied the typed mutation contract"
                    )
                } else if integrity_failure {
                    first_failure.unwrap_or_else(|| {
                        "Work graph patch evidence failed an integrity check".to_string()
                    })
                } else if !missing.is_empty() {
                    format!(
                        "durable Work graph evidence omitted required mutation(s): {}",
                        missing.join(", ")
                    )
                } else {
                    first_failure.unwrap_or_else(|| {
                        "no durable Work graph mutation evidence was recorded after Work establishment".into()
                    })
                },
                full_detail: None,
                score: None,
            }
        }
        Criterion::JournalToolArgumentSet {
            name,
            path,
            values,
            allow_extra,
        } => {
            let Some(session) = session else {
                return missing_required_session(c, "journal_tool_argument_set");
            };
            let calls = session.journal_tool_calls();
            let mut seen = BTreeSet::new();
            let mut invalid = 0;
            for call in calls.iter().filter(|call| call.name == *name) {
                match call
                    .arguments
                    .as_ref()
                    .and_then(|args| args.pointer(path))
                    .and_then(serde_json::Value::as_str)
                {
                    Some(value) if call.executed_outcome() == Some(true) => {
                        seen.insert(value);
                    }
                    _ => invalid += 1,
                }
            }
            let matched = seen.iter().filter(|&&value| values.contains(value)).count();
            let expected = values.len();
            let unexpected = if *allow_extra {
                0
            } else {
                seen.len() - matched
            };
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed: matched == expected && unexpected == 0 && invalid == 0,
                detail: format!(
                    "{name} {path}: matched {matched}/{expected}, {unexpected} unexpected values, {invalid} failed or incomplete calls"
                ),
                full_detail: serde_json::to_string(&JournalDiagnostic::Coverage {
                    expected,
                    matched,
                    unexpected,
                    invalid,
                })
                .ok(),
                score: None,
            }
        }
        Criterion::JournalDistinctArtifactReads { consumer } => {
            let Some(session) = session else {
                return missing_required_session(c, "journal_distinct_artifact_reads");
            };
            let calls = session.journal_tool_calls();
            let mut positions = std::collections::HashSet::new();
            let mut reads = 0;
            let mut failed = 0;
            let mut incomplete = 0;
            for call in calls.iter().filter(|call| call.name == *consumer) {
                if call.ok == Some(false) {
                    failed += 1;
                    continue;
                }
                let Some(args) = call
                    .arguments
                    .as_ref()
                    .and_then(serde_json::Value::as_object)
                else {
                    incomplete += 1;
                    continue;
                };
                let Some(artifact) = args.get("artifact") else {
                    continue;
                };
                let Some(handle) = artifact.as_str().filter(|s| !s.is_empty()) else {
                    incomplete += 1;
                    continue;
                };
                if call.executed_outcome() != Some(true) {
                    incomplete += 1;
                    continue;
                }
                reads += 1;
                let offset = args
                    .get("offset")
                    .and_then(|value| value.as_u64())
                    .unwrap_or(0);
                let find = args.get("find").and_then(|value| value.as_str());
                positions.insert((handle, offset, find));
            }
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed: failed == 0 && incomplete == 0 && reads > 0 && reads == positions.len(),
                detail: format!(
                    "{consumer} successful artifact reads={reads}, distinct positions={}, failed calls={failed}, incomplete={incomplete}",
                    positions.len()
                ),
                full_detail: None,
                score: None,
            }
        }
        Criterion::JournalArtifactConsumed { producer, consumer } => {
            let Some(session) = session else {
                return missing_required_session(c, "journal_artifact_consumed");
            };
            let calls = session.journal_tool_calls();
            let mut advertised = std::collections::HashSet::new();
            let mut matched = None;
            for call in calls {
                if call.name == *consumer
                    && let Some(artifact) = call
                        .arguments
                        .as_ref()
                        .and_then(|arguments| arguments.get("artifact"))
                        .and_then(|artifact| artifact.as_str())
                    && advertised.contains(artifact)
                {
                    matched = Some(artifact.to_string());
                    break;
                }
                if call.name == *producer {
                    if let Some(descriptor) = call.result_artifact.as_ref() {
                        advertised.insert(
                            astra_turn_core::tool_result_storage::session_tool_result_artifact_uri_for_descriptor(
                                descriptor,
                            ),
                        );
                    }
                    if let Some(result) = call.result.as_ref() {
                        collect_session_artifact_handles(result, &mut advertised);
                    }
                }
            }
            let passed = matched.is_some();
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed,
                detail: matched.map_or_else(
                    || {
                        format!(
                            "journal consumer {consumer} did not use a session artifact advertised by prior producer {producer}"
                        )
                    },
                    |artifact| {
                        format!(
                            "journal consumer {consumer} used producer {producer} artifact {artifact}"
                        )
                    },
                ),
                full_detail: None,
                score: None,
            }
        }
        Criterion::JournalToolValueFlow {
            producer,
            producer_document,
            producer_path,
            producer_filter,
            consumer,
            consumer_document,
            consumer_paths,
            consumer_filter,
        } => {
            let Some(session) = session else {
                return missing_required_session(c, "journal_tool_value_flow");
            };
            let mut produced = Vec::<serde_json::Value>::new();
            let mut matched = None;
            for call in session.journal_tool_calls() {
                if call.ok != Some(true) {
                    continue;
                }
                if call.name == *consumer && call_matches_predicate(&call, consumer_filter.as_ref())
                {
                    let consumer_document = journal_tool_document(&call, *consumer_document);
                    let matched_value = consumer_document.and_then(|document| {
                        produced.iter().find(|value| {
                            consumer_paths.iter().any(|path| {
                                flow_destinations_at_path(document, path)
                                    .into_iter()
                                    .any(|destination| value_flows_into(value, destination))
                            })
                        })
                    });
                    if let Some(value) = matched_value {
                        matched = Some(value.clone());
                        break;
                    }
                }
                if call.name == *producer && call_matches_predicate(&call, producer_filter.as_ref())
                {
                    let producer_value = journal_tool_document(&call, *producer_document)
                        .and_then(|document| document.pointer(producer_path));
                    if let Some(value) = producer_value.filter(|value| is_flow_scalar(value)) {
                        produced.push(value.clone());
                    }
                }
            }
            let passed = matched.is_some();
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed,
                detail: matched.map_or_else(
                    || format!(
                        "journal consumer {consumer} {consumer_document:?} paths {consumer_paths:?} did not use a scalar emitted by prior producer {producer} {producer_document:?} {producer_path:?}"
                    ),
                    |value| format!(
                        "journal consumer {consumer} used prior producer {producer} value {value}"
                    ),
                ),
                full_detail: None,
                score: None,
            }
        }
        Criterion::JournalToolValueFlowBound {
            producer,
            producer_document,
            producer_path,
            producer_capture,
            producer_filters,
            consumer,
            consumer_document,
            consumer_paths,
            consumer_capture,
            consumer_filters,
            all_consumers,
            min_turns_after_producer,
            max_turns_after_producer,
            ..
        } => {
            let Some(session) = session else {
                let mut result = missing_required_session(c, "journal_tool_value_flow_bound");
                if *all_consumers {
                    result.full_detail =
                        Some(serde_json::json!({"kind":"unavailable"}).to_string());
                }
                return result;
            };
            let capture = producer_capture
                .as_deref()
                .and_then(|pattern| regex::Regex::new(pattern).ok());
            let destination_capture = consumer_capture
                .as_deref()
                .and_then(|pattern| regex::Regex::new(pattern).ok());
            if *all_consumers {
                #[derive(Clone, Copy)]
                enum Failure {
                    Unavailable,
                    Contradicted,
                }
                let verified = (|| {
                    let stream = outcome
                        .stream_capture
                        .as_ref()
                        .ok_or(Failure::Unavailable)?;
                    if !stream.identity_verified {
                        return Err(Failure::Unavailable);
                    }
                    let root = outcome.run_id.as_deref().ok_or(Failure::Unavailable)?;
                    let execution = stream.execution.as_ref().ok_or(Failure::Unavailable)?;
                    let calls = execution
                        .tools(root, Some(session))
                        .map_err(|_| Failure::Unavailable)?;
                    let identities: std::collections::HashSet<_> = calls
                        .iter()
                        .filter_map(|call| Some((call.run_id.clone()?, call.call_id.clone()?)))
                        .collect();
                    if identities.len() != calls.len()
                        || session
                            .journal_tool_calls()
                            .iter()
                            .filter(|call| call.name == *producer || call.name == *consumer)
                            .any(|call| {
                                call.run_id.as_ref().zip(call.call_id.as_ref()).is_none_or(
                                    |(run, id)| !identities.contains(&(run.clone(), id.clone())),
                                )
                            })
                    {
                        return Err(Failure::Unavailable);
                    }
                    let mut produced = None;
                    let mut consumers = Vec::new();
                    for execution_call in calls {
                        let mut call = (*execution_call).clone();
                        if call.result.is_none() {
                            call.result = Some(serde_json::Value::String(
                                execution_call.raw_result().to_owned(),
                            ));
                        }
                        if call.name == *producer
                            && call_matches_predicates(&call, producer_filters)
                        {
                            if call.ok.is_none() {
                                return Err(Failure::Unavailable);
                            }
                            if call.ok != Some(true) || produced.is_some() {
                                return Err(Failure::Contradicted);
                            }
                            if *producer_document != JournalToolDocument::RunId
                                && journal_tool_document(&call, *producer_document).is_none()
                            {
                                return Err(Failure::Unavailable);
                            }
                            produced = Some((
                                bounded_flow_producer_value(
                                    &call,
                                    *producer_document,
                                    producer_path,
                                    capture.as_ref(),
                                    producer_capture.is_some(),
                                    consumer_capture.is_some(),
                                )
                                .ok_or(Failure::Contradicted)?,
                                call.run_id.clone().ok_or(Failure::Unavailable)?,
                                (
                                    call.turn.ok_or(Failure::Unavailable)?,
                                    call.round.ok_or(Failure::Unavailable)?,
                                ),
                            ));
                        }
                        if call.name == *consumer {
                            consumers.push(call);
                        }
                    }
                    let (value, run_id, producer_position) =
                        produced.ok_or(Failure::Contradicted)?;
                    let mut successful = false;
                    for call in consumers {
                        let consumer_run = call.run_id.as_deref().ok_or(Failure::Unavailable)?;
                        let consumer_position = (
                            call.turn.ok_or(Failure::Unavailable)?,
                            call.round.ok_or(Failure::Unavailable)?,
                        );
                        if call.ok.is_none() {
                            return Err(Failure::Unavailable);
                        }
                        if consumer_run != run_id || consumer_position <= producer_position {
                            return Err(Failure::Contradicted);
                        }
                        let document = journal_tool_document(&call, *consumer_document)
                            .ok_or(Failure::Unavailable)?;
                        if !consumer_paths.iter().any(|path| {
                            flow_destinations_at_path(document, path).into_iter().any(
                                |destination| {
                                    bounded_flow_destination_matches(
                                        &value,
                                        destination,
                                        destination_capture.as_ref(),
                                        consumer_capture.is_some(),
                                        true,
                                    )
                                },
                            )
                        }) {
                            return Err(Failure::Contradicted);
                        }
                        successful |= call.ok == Some(true)
                            && call_matches_predicates(&call, consumer_filters);
                    }
                    if successful {
                        Ok(())
                    } else {
                        Err(Failure::Contradicted)
                    }
                })();
                return CriterionResult {
                    criterion: c.clone(),
                    severity: criterion_severity(c),
                    passed: verified.is_ok(),
                    detail: if verified.is_ok() {
                        format!("all {consumer} calls used one prior {producer} value")
                    } else if matches!(verified, Err(Failure::Unavailable)) {
                        "complete execution evidence unavailable".into()
                    } else {
                        format!("same-run {producer} -> {consumer} value flow contradicted")
                    },
                    full_detail: matches!(verified, Err(Failure::Unavailable))
                        .then(|| serde_json::json!({"kind":"unavailable"}).to_string()),
                    score: None,
                };
            }
            let mut produced = Vec::<(serde_json::Value, Option<u32>)>::new();
            let mut matched = None;
            for call in session.journal_tool_calls() {
                if call.ok != Some(true) {
                    continue;
                }
                if call.name == *consumer && call_matches_predicates(&call, consumer_filters) {
                    let consumer_document = journal_tool_document(&call, *consumer_document);
                    let matched_value = consumer_document.and_then(|document| {
                        produced.iter().find(|(value, producer_turn)| {
                            let turn_separation_ok = if min_turns_after_producer.is_none()
                                && max_turns_after_producer.is_none()
                            {
                                true
                            } else {
                                producer_turn.zip(call.turn).is_some_and(
                                    |(producer_turn, consumer_turn)| {
                                        let distance = consumer_turn.saturating_sub(producer_turn);
                                        min_turns_after_producer.is_none_or(|min| distance >= min)
                                            && max_turns_after_producer
                                                .is_none_or(|max| distance <= max)
                                    },
                                )
                            };
                            turn_separation_ok
                                && consumer_paths.iter().any(|path| {
                                    flow_destinations_at_path(document, path).into_iter().any(
                                        |destination| {
                                            bounded_flow_destination_matches(
                                                value,
                                                destination,
                                                destination_capture.as_ref(),
                                                consumer_capture.is_some(),
                                                false,
                                            )
                                        },
                                    )
                                })
                        })
                    });
                    if let Some((value, _)) = matched_value {
                        matched = Some(value.clone());
                        break;
                    }
                }
                if call.name == *producer
                    && call_matches_predicates(&call, producer_filters)
                    && let Some(value) = bounded_flow_producer_value(
                        &call,
                        *producer_document,
                        producer_path,
                        capture.as_ref(),
                        producer_capture.is_some(),
                        consumer_capture.is_some(),
                    )
                {
                    produced.push((value, call.turn));
                }
            }
            let passed = matched.is_some();
            let turn_detail = min_turns_after_producer
                .map(|min| format!(" after at least {min} later visible turn(s)"))
                .unwrap_or_default();
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed,
                detail: matched.map_or_else(
                    || format!(
                        "bounded journal consumer {consumer} {consumer_document:?} paths {consumer_paths:?} did not use a scalar emitted by prior producer {producer}{turn_detail}"
                    ),
                    |value| if producer_capture.is_some() {
                        format!("bounded journal consumer {consumer} used a captured scalar from {producer}{turn_detail}")
                    } else {
                        format!("bounded journal consumer {consumer} used prior producer {producer} value {value}{turn_detail}")
                    },
                ),
                full_detail: None,
                score: None,
            }
        }
        Criterion::Judger { .. } | Criterion::HardJudger { .. } => CriterionResult {
            criterion: c.clone(),
            severity: criterion_severity(c),
            passed: false,
            detail: "judger not yet evaluated (handled by runner)".into(),
            full_detail: None,
            score: None,
        },

        Criterion::TokensBetween { min, max } => {
            let total = astra_turn_types::NormalizedPromptCacheUsage::new(
                outcome.prompt_tokens,
                outcome.cached_input_tokens,
                outcome.cache_creation_tokens,
            )
            .total_tokens_with_output(outcome.completion_tokens);
            let passed = total >= *min && total <= *max;
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed,
                detail: format!(
                    "terminal_reported_tokens={total}, expected {min}..={max}; not full model cost"
                ),
                full_detail: None,
                score: None,
            }
        }

        Criterion::DurationBetween { min_ms, max_ms } => {
            let dur = outcome.duration_ms;
            let passed = dur >= *min_ms && dur <= *max_ms;
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed,
                detail: format!("duration={dur}ms, expected {min_ms}..={max_ms}ms"),
                full_detail: None,
                score: None,
            }
        }

        Criterion::ToolSequence { tools } => {
            // Check if `tools` is an ordered subsequence of `outcome.tools_used`.
            let mut iter = outcome.tools_used.iter();
            let mut matched = 0;
            for expected in tools {
                if iter.any(|t| t == expected) {
                    matched += 1;
                }
            }
            let passed = matched == tools.len();
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed,
                detail: if passed {
                    format!("tool sequence {:?} found", tools)
                } else {
                    format!(
                        "tool sequence {:?} NOT found (matched {}/{}, actual: {:?})",
                        tools,
                        matched,
                        tools.len(),
                        outcome.tools_used
                    )
                },
                full_detail: None,
                score: None,
            }
        }

        Criterion::TurnRoundsBetween { min, max } => {
            let rounds = outcome.turn_rounds;
            let passed = rounds >= *min && rounds <= *max;
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed,
                detail: format!("turn_rounds={rounds}, expected {min}..={max}"),
                full_detail: None,
                score: None,
            }
        }

        Criterion::CacheRateAbove {
            threshold,
            min_calls,
        } => {
            let effective_calls = if outcome.total_tool_calls > 0 {
                outcome.total_tool_calls
            } else {
                outcome.tool_calls_count
            };
            if effective_calls < *min_calls {
                return CriterionResult {
                    criterion: c.clone(),
                    severity: criterion_severity(c),
                    passed: false,
                    detail: format!(
                        "too few tool calls: {effective_calls} < min_calls={min_calls} \
                         (cache rate requires at least {min_calls} calls)"
                    ),
                    full_detail: None,
                    score: None,
                };
            }
            if outcome.total_tool_calls == 0 && outcome.tool_calls_count == 0 {
                CriterionResult {
                    criterion: c.clone(),
                    severity: criterion_severity(c),
                    passed: true,
                    detail: "no tool calls — cache rate N/A (skip-pass)".into(),
                    full_detail: None,
                    score: None,
                }
            } else if outcome.total_tool_calls == 0 {
                // tool_calls_count > 0 but step_events weren't parsed.
                // This means step_events.jsonl was missing or unreadable.
                CriterionResult {
                    criterion: c.clone(),
                    severity: criterion_severity(c),
                    passed: false,
                    detail: format!(
                        "step_events missing: tool_calls_count={} but total_tool_calls=0 \
                         (cannot compute cache rate)",
                        outcome.tool_calls_count
                    ),
                    full_detail: None,
                    score: None,
                }
            } else {
                let rate = outcome.cache_hits as f64 / outcome.total_tool_calls as f64;
                let passed = rate >= *threshold;
                CriterionResult {
                    criterion: c.clone(),
                    severity: criterion_severity(c),
                    passed,
                    detail: format!(
                        "cache_rate={:.1}% ({}/{}), threshold={:.0}%",
                        rate * 100.0,
                        outcome.cache_hits,
                        outcome.total_tool_calls,
                        threshold * 100.0
                    ),
                    full_detail: None,
                    score: None,
                }
            }
        }
        Criterion::PromptCacheTokens {
            min_read,
            min_creation,
            max_creation,
        } => {
            if *min_creation == 0 && max_creation.is_none() {
                let Some(read) = primary_execution_cache_read_tokens(executions) else {
                    return CriterionResult {
                        criterion: c.clone(), severity: criterion_severity(c), passed: false,
                        detail: "primary cache-read evidence unavailable: missing, incomplete, conflicting, or overlapping execution capture".into(),
                        full_detail: None, score: None,
                    };
                };
                return CriterionResult {
                    criterion: c.clone(),
                    severity: criterion_severity(c),
                    passed: read >= *min_read,
                    detail: format!(
                        "primary_prompt_cache read={read}, expected read>={min_read}; creation unknown or unused"
                    ),
                    full_detail: None,
                    score: None,
                };
            }
            let Some(usage) = primary_cache else {
                return CriterionResult {
                    criterion: c.clone(), severity: criterion_severity(c), passed: false,
                    detail: match primary_execution_cache_read(executions) {
                        Some(measured) => format!(
                            "primary cache read={}; cache creation bounds unavailable without a complete input split",
                            measured.cache_read_tokens
                        ),
                        None => "primary prompt-cache evidence unavailable: missing, incomplete, conflicting, or overlapping execution capture".into(),
                    },
                    full_detail: None, score: None,
                };
            };
            let read_ok = usage.cache_read_tokens >= *min_read;
            let creation_floor_ok = usage.cache_creation_tokens >= *min_creation;
            let creation_ceiling_ok = match max_creation {
                Some(max) => usage.cache_creation_tokens <= *max,
                None => true,
            };
            let passed = read_ok && creation_floor_ok && creation_ceiling_ok;
            let ceiling_desc = match max_creation {
                Some(max) => format!(", creation<={max}"),
                None => String::new(),
            };
            CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed,
                detail: format!(
                    "primary_prompt_cache read={} creation={}, expected read>={} creation>={}{}",
                    usage.cache_read_tokens,
                    usage.cache_creation_tokens,
                    min_read,
                    min_creation,
                    ceiling_desc
                ),
                full_detail: None,
                score: None,
            }
        }
        Criterion::PromptCacheReuseScope { scope } => {
            evaluate_prompt_cache_reuse_scope(c, *scope, executions)
        }
        Criterion::ProviderPromptCacheReadRatio {
            min,
            warmup_turns,
            warmup_rounds,
        } => {
            let (warmup, unit) = if *warmup_rounds > 0 {
                (*warmup_rounds as usize, "round")
            } else {
                (*warmup_turns as usize, "turn")
            };
            let Some(groups) =
                primary_execution_cache_groups(executions, *warmup_rounds > 0, false)
            else {
                return CriterionResult {
                        criterion: c.clone(),
                        severity: criterion_severity(c),
                        passed: false,
                        detail: "primary prompt-cache evidence unavailable: incomplete, conflicting, or unordered execution coverage".into(),
                        full_detail: None,
                        score: None,
                    };
            };
            let usage_count: usize = groups.iter().map(Vec::len).sum();
            let measured = groups.iter().flatten().skip(warmup);
            let mut input = 0_u128;
            let mut read = 0_u128;
            let mut observations = 0_usize;
            for usage in measured {
                input += u128::from(usage.input_tokens);
                read += u128::from(usage.cache_read_tokens);
                observations += 1;
            }
            let count_label = if unit == "turn" { "turns" } else { "rounds" };
            if observations == 0 || input == 0 {
                CriterionResult {
                    criterion: c.clone(),
                    severity: criterion_severity(c),
                    passed: false,
                    detail: format!(
                        "no provider usage after {} warmup {unit}(s) (usage observations={})",
                        warmup, usage_count
                    ),
                    full_detail: None,
                    score: None,
                }
            } else {
                let ratio = read as f64 / input as f64;
                CriterionResult {
                    criterion: c.clone(),
                    severity: criterion_severity(c),
                    // Token counts are exact integers; tolerate only the
                    // representational epsilon at an exact decimal
                    // boundary such as 9_800 / 10_000 == 0.98.
                    passed: ratio >= *min || (ratio - *min).abs() <= 1e-12,
                    detail: format!(
                        "provider_prompt_cache_read_ratio={:.2}% \
                             (read={read}, input={input}, {count_label}={observations}, \
                             warmup_{unit}={warmup}), expected >= {:.2}%",
                        ratio * 100.0,
                        min * 100.0
                    ),
                    full_detail: None,
                    score: None,
                }
            }
        }
        Criterion::ProviderPromptCacheReadNonregressionRatio {
            min,
            min_pairs,
            max_identity_transitions_per_run,
        } => match session {
            None => missing_required_session(c, "provider cache-read nonregression"),
            Some(capture) => match assess_cache_read_nonregression(capture) {
                Err(detail) => CriterionResult {
                    criterion: c.clone(),
                    severity: criterion_severity(c),
                    passed: false,
                    detail,
                    full_detail: None,
                    score: None,
                },
                Ok(assessment) => {
                    let enough_pairs = assessment.scored_pairs >= *min_pairs
                        && assessment
                            .minimum_pairs_per_multi_observation_run
                            .is_some_and(|pairs| pairs >= *min_pairs);
                    let transitions_ok = assessment.max_identity_transitions_per_run
                        <= *max_identity_transitions_per_run;
                    let ratio_ok = assessment
                        .worst_ratio
                        .is_some_and(|ratio| ratio >= *min || (ratio - *min).abs() <= 1e-12);
                    CriterionResult {
                        criterion: c.clone(),
                        severity: criterion_severity(c),
                        passed: enough_pairs && transitions_ok && ratio_ok,
                        detail: format!(
                            "cache_read_nonregression worst={:.2}%, pairs={}, min_pairs_per_run={}, max_transitions_per_run={}, expected >= {:.2}%, pairs/run>={}, transitions/run<={}",
                            assessment.worst_ratio.unwrap_or_default() * 100.0,
                            assessment.scored_pairs,
                            assessment
                                .minimum_pairs_per_multi_observation_run
                                .unwrap_or_default(),
                            assessment.max_identity_transitions_per_run,
                            min * 100.0,
                            min_pairs,
                            max_identity_transitions_per_run,
                        ),
                        full_detail: None,
                        score: None,
                    }
                }
            },
        },
        Criterion::ProviderStablePrefixCacheCoverage {
            min,
            min_observations,
        } => match session {
            None => missing_required_session(c, "provider stable-prefix cache coverage"),
            Some(capture) => {
                let report = analyze_pipeline_health(capture, &[]);
                let enough_observations =
                    report.provider_prefix_cache_observations >= *min_observations;
                let coverage_ok = report
                    .stable_prefix_cache_coverage
                    .is_some_and(|coverage| coverage >= *min || (coverage - *min).abs() <= 1e-12);
                let evidence_valid = report.invalid_events == 0;
                let coverage = report
                    .stable_prefix_cache_coverage
                    .map(|coverage| format!("{:.2}%", coverage * 100.0))
                    .unwrap_or_else(|| "unknown".into());
                CriterionResult {
                    criterion: c.clone(),
                    severity: criterion_severity(c),
                    passed: evidence_valid && enough_observations && coverage_ok,
                    detail: format!(
                        "provider_stable_prefix_cache_coverage={} (read={}, eligible={}, provider-prefix observations={}, eligible observations={}, invalid events={}), expected >= {:.2}% and observations >= {}",
                        coverage,
                        report.stable_prefix_cache_read_tokens,
                        report.stable_prefix_cache_eligible_tokens,
                        report.provider_prefix_cache_observations,
                        report.stable_prefix_cache_observations,
                        report.invalid_events,
                        min * 100.0,
                        min_observations,
                    ),
                    full_detail: None,
                    score: None,
                }
            }
        },
        Criterion::PipelineAlertCount {
            rule,
            max,
            optional,
        } => match session {
            None if *optional => CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed: true,
                detail: "session unavailable — skipped pipeline alert check".into(),
                full_detail: None,
                score: None,
            },
            None => CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed: false,
                detail: "session unavailable — cannot inspect pipeline alerts".into(),
                full_detail: None,
                score: None,
            },
            Some(capture) => {
                let report = analyze_pipeline_health(capture, &[]);
                if report.invalid_events > 0 {
                    if *optional {
                        return CriterionResult {
                            criterion: c.clone(),
                            severity: criterion_severity(c),
                            passed: true,
                            detail: format!(
                                "pipeline evidence incomplete: {} invalid event payload(s); optional criterion skipped",
                                report.invalid_events
                            ),
                            full_detail: None,
                            score: Some(1.0),
                        };
                    }
                    return CriterionResult {
                        criterion: c.clone(),
                        severity: criterion_severity(c),
                        passed: false,
                        detail: format!(
                            "pipeline evidence incomplete: {} invalid event payload(s)",
                            report.invalid_events
                        ),
                        full_detail: None,
                        score: None,
                    };
                }
                let count = report
                    .alerts
                    .iter()
                    .filter(|alert| alert.rule == *rule)
                    .count() as u32;
                CriterionResult {
                    criterion: c.clone(),
                    severity: criterion_severity(c),
                    passed: count <= *max,
                    detail: format!("pipeline_alert[{rule}]={count}, expected <= {max}"),
                    full_detail: None,
                    score: None,
                }
            }
        },
        Criterion::PipelineAvgCacheHitRatio { min, optional } => match session {
            None if *optional => CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed: true,
                detail: "session unavailable — skipped pipeline cache ratio check".into(),
                full_detail: None,
                score: None,
            },
            None => CriterionResult {
                criterion: c.clone(),
                severity: criterion_severity(c),
                passed: false,
                detail: "session unavailable — cannot inspect pipeline cache ratio".into(),
                full_detail: None,
                score: None,
            },
            Some(capture) => {
                let report = analyze_pipeline_health(capture, executions);
                if report.invalid_events > 0 {
                    if *optional {
                        return CriterionResult {
                            criterion: c.clone(),
                            severity: criterion_severity(c),
                            passed: true,
                            detail: format!(
                                "pipeline evidence incomplete: {} invalid event payload(s); optional criterion skipped",
                                report.invalid_events
                            ),
                            full_detail: None,
                            score: Some(1.0),
                        };
                    }
                    return CriterionResult {
                        criterion: c.clone(),
                        severity: criterion_severity(c),
                        passed: false,
                        detail: format!(
                            "pipeline evidence incomplete: {} invalid event payload(s)",
                            report.invalid_events
                        ),
                        full_detail: None,
                        score: Some(0.0),
                    };
                }
                let Some(mean) = report.avg_cache_hit_ratio else {
                    return CriterionResult {
                        criterion: c.clone(),
                        severity: criterion_severity(c),
                        passed: *optional,
                        detail: format!(
                            "primary request-group cache mean {}; {}",
                            report.cache_read_share_label(),
                            if *optional {
                                "optional criterion skipped"
                            } else {
                                "cannot evaluate cache ratio"
                            }
                        ),
                        full_detail: None,
                        score: None,
                    };
                };
                let passed = mean >= *min;
                CriterionResult {
                    criterion: c.clone(),
                    severity: criterion_severity(c),
                    passed,
                    detail: format!(
                        "primary_request_group_mean_cache_read_share={:.1}%, expected >= {:.1}%",
                        mean * 100.0,
                        min * 100.0
                    ),
                    full_detail: None,
                    score: None,
                }
            }
        },
    }
}

fn criterion_allows_incomplete_capture(c: &Criterion) -> bool {
    matches!(
        c,
        Criterion::SessionEventCount { optional: true, .. }
            | Criterion::JournalToolCalled { optional: true, .. }
            | Criterion::PipelineAlertCount { optional: true, .. }
            | Criterion::PipelineAvgCacheHitRatio { optional: true, .. }
    )
}

#[derive(Debug, Clone, Copy)]
struct CacheReadNonregressionAssessment {
    scored_pairs: u32,
    minimum_pairs_per_multi_observation_run: Option<u32>,
    max_identity_transitions_per_run: u32,
    worst_ratio: Option<f64>,
}

fn assess_cache_read_nonregression(
    capture: &SessionCapture,
) -> Result<CacheReadNonregressionAssessment, String> {
    use astra_turn_core::pipeline_journal::{PipelineEventKind, PipelineJournalEvent};

    type ObservationKey = (String, String, u32, u32);
    let mut observations = std::collections::BTreeMap::<
        ObservationKey,
        astra_turn_core::context_feedback::RuntimeFeedbackFrame,
    >::new();
    let mut feedback_events = 0_u32;

    for event in capture
        .events
        .iter()
        .filter(|event| event.event_type == "pipeline_feedback")
    {
        feedback_events = feedback_events.saturating_add(1);
        let metadata = event.raw.get("metadata").ok_or_else(|| {
            "cache-read nonregression evidence missing typed metadata".to_string()
        })?;
        let feedback: PipelineJournalEvent =
            serde_json::from_value(metadata.clone()).map_err(|_| {
                "cache-read nonregression evidence has invalid typed metadata".to_string()
            })?;
        let frame = feedback.runtime_feedback.ok_or_else(|| {
            "cache-read nonregression evidence missing canonical runtime feedback".to_string()
        })?;
        let outer_turn = event.raw.get("turn").and_then(serde_json::Value::as_u64);
        if feedback.kind != PipelineEventKind::Feedback
            || feedback.turn != frame.progress.session_turn
            || outer_turn != Some(u64::from(frame.progress.session_turn))
            || !frame.is_valid()
        {
            return Err(
                "cache-read nonregression evidence failed typed identity validation".into(),
            );
        }
        if frame.context.prompt_cache_identity.is_none() || frame.request_cache_read().is_none() {
            return Err(
                "cache-read nonregression evidence requires prompt_cache_identity and measured request reads"
                    .into(),
            );
        }
        let key = (
            frame.identity.session_id.clone(),
            frame.identity.run_id.clone(),
            frame.progress.session_turn,
            frame.progress.llm_rounds_completed,
        );
        if let Some(existing) = observations.get(&key) {
            if existing != &frame {
                return Err(
                    "cache-read nonregression evidence contains conflicting mirrored observations"
                        .into(),
                );
            }
        } else {
            observations.insert(key, frame);
        }
    }

    if feedback_events == 0 {
        return Err("no canonical pipeline feedback for provider cache-read nonregression".into());
    }

    let mut runs = std::collections::BTreeMap::<
        (String, String),
        Vec<astra_turn_core::context_feedback::RuntimeFeedbackFrame>,
    >::new();
    for ((session_id, run_id, _, _), frame) in observations {
        runs.entry((session_id, run_id)).or_default().push(frame);
    }

    let mut scored_pairs = 0_u32;
    let mut minimum_pairs_per_multi_observation_run: Option<u32> = None;
    let mut max_identity_transitions_per_run = 0_u32;
    let mut worst_ratio: Option<f64> = None;
    for frames in runs.values_mut() {
        frames.sort_by_key(|frame| {
            (
                frame.progress.session_turn,
                frame.progress.llm_rounds_completed,
            )
        });
        let mut run_pairs = 0_u32;
        let mut run_identity_transitions = 0_u32;
        // A zero cache-read observation can establish the single cold
        // anchor for an identity epoch.  Once that anchor has been consumed,
        // another zero is evidence of a reuse failure, not another boundary.
        let mut skipped_cold_boundary = false;
        for pair in frames.windows(2) {
            let previous = &pair[0];
            let current = &pair[1];
            if previous.context.prompt_cache_identity != current.context.prompt_cache_identity {
                run_identity_transitions = run_identity_transitions.saturating_add(1);
                skipped_cold_boundary = false;
                continue;
            }
            let previous_cache_read = previous
                .request_cache_read()
                .expect("validated request cache read")
                .cache_read_tokens;
            // The first observation after a cold boundary establishes a
            // cache-read count anchor but is not itself a scored pair.
            // Reads can include conversation history beyond the system/tool
            // prefixes tracked by the identity. This compares read counts,
            // not stable-prefix coverage or absolute input hit share.
            // Only that one boundary is exempt: a later zero must remain a
            // scored 0% observation and cannot be erased by later recovery.
            if previous_cache_read == 0 && !skipped_cold_boundary {
                skipped_cold_boundary = true;
                continue;
            }
            let current_cache_read = current
                .request_cache_read()
                .expect("validated request cache read")
                .cache_read_tokens;
            let ratio = if previous_cache_read == 0 {
                0.0
            } else {
                current_cache_read as f64 / previous_cache_read as f64
            };
            scored_pairs = scored_pairs.saturating_add(1);
            run_pairs = run_pairs.saturating_add(1);
            worst_ratio = Some(worst_ratio.map_or(ratio, |worst| worst.min(ratio)));
        }
        if frames.len() >= 2 {
            minimum_pairs_per_multi_observation_run = Some(
                minimum_pairs_per_multi_observation_run
                    .map_or(run_pairs, |minimum| minimum.min(run_pairs)),
            );
        }
        max_identity_transitions_per_run =
            max_identity_transitions_per_run.max(run_identity_transitions);
    }

    Ok(CacheReadNonregressionAssessment {
        scored_pairs,
        minimum_pairs_per_multi_observation_run,
        max_identity_transitions_per_run,
        worst_ratio,
    })
}

/// Safe evidence retained at grading time: the aggregate outcome deliberately
/// drops physical captures, so the progress observer cannot reconstruct this.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CacheScopeDiagnostic {
    scope: PromptCacheReuseScope,
    observations: Option<usize>,
    // Decimal u128 avoids truncating the sum of provider-owned u64 counters.
    post_cold_cache_read_tokens: Option<String>,
    executions: Vec<CacheScopeExecutionDiagnostic>,
    executions_omitted: usize,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CacheScopeExecutionDiagnostic {
    capture: CacheScopeCaptureStatus,
    run_matches: Option<bool>,
    session_matches: Option<bool>,
    scope_count: Option<usize>,
    cache_read_tokens: Option<u64>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum CacheScopeCaptureStatus {
    Missing,
    IdentityUnverified,
    CaptureDiagnostic,
    SnapshotPending,
    StreamGap,
    Verified,
}

impl CacheScopeDiagnostic {
    pub(crate) fn safe_value(&self) -> serde_json::Result<serde_json::Value> {
        if self
            .post_cold_cache_read_tokens
            .as_ref()
            .is_some_and(|value| {
                value.parse::<u128>().is_err() || value.bytes().any(|b| !b.is_ascii_digit())
            })
        {
            return Err(serde::de::Error::custom("invalid cache read sum"));
        }
        serde_json::to_value(self)
    }

    fn capture(
        scope: PromptCacheReuseScope,
        executions: &[&RunOutcome],
        observed: Option<(usize, u128)>,
    ) -> String {
        let session = executions.first().and_then(|o| o.session_id.as_deref());
        let evidence = executions
            .iter()
            .take(16)
            .map(|execution| {
                let capture = execution.explain_capture.as_ref();
                let graph = capture.and_then(|capture| capture.canonical_graph());
                let status = match capture {
                    None => CacheScopeCaptureStatus::Missing,
                    Some(c) if !c.identity_verified => CacheScopeCaptureStatus::IdentityUnverified,
                    Some(c) if !c.diagnostics.is_empty() => {
                        CacheScopeCaptureStatus::CaptureDiagnostic
                    }
                    Some(c) if c.snapshot_pending => CacheScopeCaptureStatus::SnapshotPending,
                    Some(c) if c.gap_unrecovered => CacheScopeCaptureStatus::StreamGap,
                    Some(_) => CacheScopeCaptureStatus::Verified,
                };
                CacheScopeExecutionDiagnostic {
                    capture: status,
                    run_matches: capture.map(|c| {
                        c.events
                            .iter()
                            .all(|event| execution.run_id.as_deref() == Some(event.run_id.as_str()))
                    }),
                    session_matches: session
                        .filter(|id| !id.is_empty())
                        .map(|id| execution.session_id.as_deref() == Some(id)),
                    scope_count: graph.as_ref().map(|g| g.execution_scope_coverage().len()),
                    cache_read_tokens: graph
                        .as_ref()
                        .and_then(|g| g.primary_prompt_cache_read_tokens()),
                }
            })
            .collect();
        serde_json::to_string(&Self {
            scope,
            observations: observed.map(|(count, _)| count),
            post_cold_cache_read_tokens: observed.map(|(_, reads)| reads.to_string()),
            executions: evidence,
            executions_omitted: executions.len().saturating_sub(16),
        })
        .expect("bounded numeric cache diagnostic serializes")
    }
}

fn evaluate_prompt_cache_reuse_scope(
    criterion: &Criterion,
    scope: PromptCacheReuseScope,
    executions: &[&RunOutcome],
) -> CriterionResult {
    let intra = scope == PromptCacheReuseScope::IntraTurnRounds;
    // Intra-run requests retain the run boundary; conversation turns do not.
    let Some(groups) =
        crate::explain_capture::primary_execution_cache_read_groups(executions, intra, intra)
    else {
        return CriterionResult {
            criterion: criterion.clone(),
            severity: criterion_severity(criterion),
            passed: false,
            detail: "required prompt-cache scope: evidence unavailable: incomplete, conflicting, or unordered primary execution coverage".into(),
            full_detail: Some(CacheScopeDiagnostic::capture(scope, executions, None)),
            score: None,
        };
    };
    let (observations, reuse_reads, boundary) = if intra {
        let witness = groups
            .iter()
            .map(|requests| {
                let reads: u128 = requests
                    .iter()
                    .skip(1)
                    .flatten()
                    .map(|read| u128::from(*read))
                    .sum();
                (requests.len(), reads)
            })
            .max_by_key(|(count, reads)| (*count >= 2 && *reads > 0, *reads, *count))
            .unwrap_or((0, 0));
        (witness.0, witness.1, "intra_turn_rounds")
    } else {
        let reads: u128 = groups
            .iter()
            .skip(1)
            .flatten()
            .flatten()
            .map(|read| u128::from(*read))
            .sum();
        (groups.len(), reads, "conversation_turns")
    };
    CriterionResult {
        criterion: criterion.clone(),
        severity: criterion_severity(criterion),
        passed: observations >= 2 && reuse_reads > 0,
        detail: format!(
            "required prompt-cache scope={boundary}: observations={observations}, \
             post-cold cache_read_tokens={reuse_reads} (known reads only), expected >=2 observations and read>0"
        ),
        full_detail: Some(CacheScopeDiagnostic::capture(
            scope,
            executions,
            Some((observations, reuse_reads)),
        )),
        score: None,
    }
}

/// Reject a criterion whose bounds are internally inconsistent —
/// typos in YAML (`min: 5, max: 2`, `threshold: 2.0`, empty expect
/// list) otherwise turn into permanent-FAIL or permanent-PASS cases
/// that look like real bugs. Return `Err` with the precise field
/// name so the case author sees exactly what to change.
///
/// Called by `Case::from_path` at load time so the whole suite fails
/// fast on a typo rather than at runtime.
const MAX_COMPOSITE_DEPTH: usize = 4;

fn validate_json_pointer(label: &str, path: &str) -> Result<(), String> {
    // RFC 6901 defines the empty string as the pointer to the whole document.
    if !path.is_empty() && !path.starts_with('/') {
        return Err(format!(
            "{label} must be an RFC 6901 JSON pointer; got {path:?}"
        ));
    }
    let bytes = path.as_bytes();
    for index in 0..bytes.len() {
        if bytes[index] == b'~' && !matches!(bytes.get(index + 1), Some(b'0' | b'1')) {
            return Err(format!(
                "{label} contains an invalid RFC 6901 escape at byte {index}; only ~0 and ~1 are valid"
            ));
        }
    }
    Ok(())
}

pub fn validate_criterion(c: &Criterion) -> Result<(), String> {
    validate_criterion_at_depth(c, 0)
}

fn validate_criterion_at_depth(c: &Criterion, composite_depth: usize) -> Result<(), String> {
    match c {
        Criterion::ExecutionToolCount {
            name,
            min,
            max,
            predicates,
            ok,
            error_contains,
            ..
        } => {
            if name.trim().is_empty() || name.len() > 128 || min > max || predicates.len() > 16 {
                return Err("ExecutionToolCount requires a bounded tool, ordered count bounds and at most 16 predicates".into());
            }
            if *min == 0 && !predicates.is_empty() {
                return Err("ExecutionToolCount negative document predicates require raw evidence, not a display transcript".into());
            }
            if error_contains.as_ref().is_some_and(|needle| {
                needle.is_empty() || needle.len() > 4096 || *min == 0 || *ok != Some(false)
            }) {
                return Err("ExecutionToolCount.error_contains requires positive count, ok:false and 1..=4096 bytes".into());
            }
            for predicate in predicates {
                predicate.validate()?;
                if !matches!(
                    predicate.document,
                    JournalToolDocument::Arguments | JournalToolDocument::Result
                ) {
                    return Err(
                        "ExecutionToolCount accepts only transcript arguments or result documents"
                            .into(),
                    );
                }
                validate_json_pointer("ExecutionToolCount predicate", &predicate.path)?;
            }
            Ok(())
        }
        Criterion::ExecutionToolSequence { tools, steps, .. } => {
            if tools.is_empty()
                || tools.len() > 64
                || tools
                    .iter()
                    .any(|name| name.trim().is_empty() || name.len() > 128)
            {
                return Err("ExecutionToolSequence requires 1..=64 bounded tool names".into());
            }
            if !steps.is_empty() && steps.len() != tools.len() {
                return Err("ExecutionToolSequence steps must match the tool count".into());
            }
            let mut names = std::collections::HashSet::new();
            for step in steps {
                if step.predicates.len() > 16 || step.bindings.len() > 16 {
                    return Err(
                        "ExecutionToolSequence step exceeds the predicate or binding limit".into(),
                    );
                }
                for predicate in &step.predicates {
                    predicate.validate()?;
                    if !matches!(
                        predicate.document,
                        JournalToolDocument::Arguments | JournalToolDocument::Result
                    ) {
                        return Err(
                            "ExecutionToolSequence accepts arguments or result documents".into(),
                        );
                    }
                    validate_json_pointer("ExecutionToolSequence predicate", &predicate.path)?;
                }
                for binding in &step.bindings {
                    if binding.name.is_empty()
                        || binding.name.len() > 64
                        || !binding
                            .name
                            .bytes()
                            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
                        || !matches!(
                            binding.document,
                            JournalToolDocument::Arguments | JournalToolDocument::Result
                        )
                    {
                        return Err(
                            "ExecutionToolSequence binding name or document is invalid".into()
                        );
                    }
                    names.insert(&binding.name);
                    if names.len() > 32 {
                        return Err("ExecutionToolSequence exceeds the binding limit".into());
                    }
                    validate_json_pointer("ExecutionToolSequence binding", &binding.path)?;
                    if let Some(pattern) = &binding.capture
                        && (pattern.len() > 512
                            || Regex::new(pattern).map_or(true, |regex| regex.captures_len() != 2))
                    {
                        return Err(
                            "ExecutionToolSequence capture requires one bounded regex group".into(),
                        );
                    }
                }
            }
            Ok(())
        }
        Criterion::ExecutionChildCount { min, max } => {
            if min > max || *max > 200 {
                return Err(
                    "ExecutionChildCount requires ordered bounds within the captured tree limit"
                        .into(),
                );
            }
            Ok(())
        }
        Criterion::ToolsCountBetween { min, max } => {
            if min > max {
                return Err(format!(
                    "ToolsCountBetween: min ({min}) > max ({max}); case will always FAIL"
                ));
            }
            Ok(())
        }
        Criterion::ProviderPromptCacheReadNonregressionRatio { min, min_pairs, .. } => {
            if !min.is_finite() || *min < 0.0 || *min > 1.0 {
                return Err(format!(
                    "ProviderPromptCacheReadNonregressionRatio.min must be finite in [0.0, 1.0]; got {min}"
                ));
            }
            if *min_pairs == 0 {
                return Err(
                    "ProviderPromptCacheReadNonregressionRatio.min_pairs must be >= 1".into(),
                );
            }
            Ok(())
        }
        Criterion::ProviderStablePrefixCacheCoverage {
            min,
            min_observations,
        } => {
            if !min.is_finite() || *min < 0.0 || *min > 1.0 {
                return Err(format!(
                    "ProviderStablePrefixCacheCoverage.min must be finite in [0.0, 1.0]; got {min}"
                ));
            }
            if *min_observations == 0 {
                return Err(
                    "ProviderStablePrefixCacheCoverage.min_observations must be >= 1".into(),
                );
            }
            Ok(())
        }
        Criterion::JournalChildToolCallCount {
            parent,
            child,
            min,
            max,
            min_distinct_child_runs,
        } => {
            if parent.trim().is_empty() || child.trim().is_empty() {
                return Err("JournalChildToolCallCount tool names must not be empty".into());
            }
            if min > max {
                return Err(format!(
                    "JournalChildToolCallCount: min ({min}) > max ({max})"
                ));
            }
            if *min_distinct_child_runs > *max || (*min > 0 && *min_distinct_child_runs == 0) {
                return Err(format!(
                    "JournalChildToolCallCount: min_distinct_child_runs ({min_distinct_child_runs}) must be 1..={max} when min > 0, or 0..={max} when min = 0"
                ));
            }
            Ok(())
        }
        Criterion::JournalToolSequence { tools } => {
            if tools.is_empty() {
                return Err("JournalToolSequence.tools must not be empty".into());
            }
            for (i, tool) in tools.iter().enumerate() {
                if tool.trim().is_empty() {
                    return Err(format!("JournalToolSequence.tools[{i}] must not be empty"));
                }
            }
            Ok(())
        }
        Criterion::JournalToolPrecedence {
            predecessor,
            successor,
        } => {
            if predecessor.trim().is_empty() || successor.trim().is_empty() {
                return Err("JournalToolPrecedence tool names must not be empty".into());
            }
            if predecessor == successor {
                return Err("JournalToolPrecedence requires distinct tool names".into());
            }
            Ok(())
        }
        Criterion::JournalWorkItemExecutionFromStart { min_distinct_items } => {
            if *min_distinct_items == 0 {
                return Err(
                    "JournalWorkItemExecutionFromStart.min_distinct_items must be at least 1"
                        .into(),
                );
            }
            Ok(())
        }
        Criterion::JournalWorkReplacementLifecycle {
            initial_items,
            cancelled_items,
            added_items,
            delivered_items,
            cancellation_after_deliveries,
            added_execution_after_initial_deliveries,
            ..
        } => {
            if *initial_items == 0
                || *cancelled_items == 0
                || *added_items == 0
                || initial_items
                    .checked_sub(*cancelled_items)
                    .and_then(|remaining| remaining.checked_add(*added_items))
                    != Some(*delivered_items)
                || *cancellation_after_deliveries > *delivered_items
                || *added_execution_after_initial_deliveries
                    > initial_items.saturating_sub(*cancelled_items)
            {
                return Err("JournalWorkReplacementLifecycle requires consistent positive initial/cancel/add counts and a reachable delivery bound".into());
            }
            Ok(())
        }
        Criterion::JournalWorkGraphPatch {
            require_addition,
            require_active_revision,
            require_retired_revision,
            require_cancelled_revision,
            require_superseded_revision,
            require_dependency_change,
            require_atomic_retire_and_add,
        } => {
            if !require_addition
                && !require_active_revision
                && !require_retired_revision
                && !require_cancelled_revision
                && !require_superseded_revision
                && !require_dependency_change
                && !require_atomic_retire_and_add
            {
                return Err(
                    "JournalWorkGraphPatch requires at least one mutation dimension".into(),
                );
            }
            Ok(())
        }
        Criterion::JournalToolCallCount {
            name,
            min,
            max,
            document,
            path,
            equals,
            ..
        } => {
            if name.trim().is_empty() {
                return Err("JournalToolCallCount.name must not be empty".into());
            }
            if min > max {
                return Err(format!(
                    "JournalToolCallCount: min ({min}) > max ({max}); case will always FAIL"
                ));
            }
            let predicate_fields = [document.is_some(), path.is_some(), equals.is_some()];
            if predicate_fields.iter().any(|present| *present)
                && !predicate_fields.iter().all(|present| *present)
            {
                return Err(
                    "JournalToolCallCount structural filtering requires document, path, and equals together"
                        .into(),
                );
            }
            if let Some(path) = path
                && !path.is_empty()
                && !path.starts_with('/')
            {
                return Err(
                    "JournalToolCallCount.path must be empty or a JSON pointer beginning with '/'"
                        .into(),
                );
            }
            Ok(())
        }
        Criterion::JournalToolOutcomeCount { name, min, max, .. } => {
            if name.trim().is_empty() {
                return Err("JournalToolOutcomeCount.name must not be empty".into());
            }
            if min > max {
                return Err(format!(
                    "JournalToolOutcomeCount: min ({min}) > max ({max}); case will always FAIL"
                ));
            }
            Ok(())
        }
        Criterion::JournalToolSuccessRatio {
            min,
            min_calls,
            allowed_failures,
        } => {
            if !min.is_finite() || !(0.0..=1.0).contains(min) {
                return Err(format!(
                    "JournalToolSuccessRatio.min must be finite in [0.0, 1.0]; got {min}"
                ));
            }
            if *min_calls == 0 {
                return Err("JournalToolSuccessRatio.min_calls must be >= 1".into());
            }
            if allowed_failures >= min_calls {
                return Err(
                    "JournalToolSuccessRatio.allowed_failures must be less than min_calls".into(),
                );
            }
            Ok(())
        }
        Criterion::JournalToolJson {
            name,
            path,
            document: _,
            equals,
            where_match,
            allow_missing,
        } => {
            if name.trim().is_empty() {
                return Err("JournalToolJson.name must not be empty".into());
            }
            validate_json_pointer("JournalToolJson.path", path)?;
            if let Some(predicate) = where_match {
                predicate.validate()?;
                validate_json_pointer("JournalToolJson.where_match.path", &predicate.path)?;
            }
            if *allow_missing && !equals.is_null() {
                return Err("JournalToolJson.allow_missing requires equals: null".into());
            }
            Ok(())
        }
        Criterion::JournalToolJsonContains {
            name,
            path,
            contains,
            ..
        } => {
            if name.trim().is_empty() {
                return Err("JournalToolJsonContains.name must not be empty".into());
            }
            if contains.is_empty() {
                return Err("JournalToolJsonContains.contains must not be empty".into());
            }
            if !path.is_empty() && !path.starts_with('/') {
                return Err(format!(
                    "JournalToolJsonContains.path must be an RFC 6901 JSON pointer; got {path:?}"
                ));
            }
            Ok(())
        }
        Criterion::JournalToolArgumentSet {
            name, path, values, ..
        } => {
            if name.trim().is_empty()
                || values.is_empty()
                || values.iter().any(|v| v.trim().is_empty())
            {
                return Err("JournalToolArgumentSet requires a name and nonempty values".into());
            }
            validate_json_pointer("JournalToolArgumentSet.path", path)
        }
        Criterion::JournalDistinctArtifactReads { consumer } => {
            if consumer.trim().is_empty() {
                return Err("JournalDistinctArtifactReads consumer must not be empty".into());
            }
            Ok(())
        }
        Criterion::JournalArtifactConsumed { producer, consumer } => {
            if producer.trim().is_empty() || consumer.trim().is_empty() {
                return Err(
                    "JournalArtifactConsumed producer and consumer must not be empty".into(),
                );
            }
            Ok(())
        }
        Criterion::JournalToolValueFlow {
            producer,
            producer_path,
            producer_filter,
            consumer,
            consumer_paths,
            consumer_filter,
            ..
        } => {
            for predicate in producer_filter.iter().chain(consumer_filter) {
                predicate.validate()?;
            }
            if producer.trim().is_empty() || consumer.trim().is_empty() {
                return Err("JournalToolValueFlow producer and consumer must not be empty".into());
            }
            if consumer_paths.is_empty() {
                return Err("JournalToolValueFlow.consumer_paths must not be empty".into());
            }
            if consumer_paths.iter().any(String::is_empty) {
                return Err("JournalToolValueFlow.consumer_paths entries must not be empty".into());
            }
            for (label, path) in std::iter::once(("producer_path", producer_path))
                .chain(consumer_paths.iter().map(|path| ("consumer_paths", path)))
                .chain(
                    producer_filter
                        .iter()
                        .map(|predicate| ("producer_filter.path", &predicate.path)),
                )
                .chain(
                    consumer_filter
                        .iter()
                        .map(|predicate| ("consumer_filter.path", &predicate.path)),
                )
            {
                if !path.is_empty() && !path.starts_with('/') {
                    return Err(format!(
                        "JournalToolValueFlow.{label} must be an RFC 6901 JSON pointer; got {path:?}"
                    ));
                }
            }
            Ok(())
        }
        Criterion::JournalToolValueFlowBound {
            producer,
            producer_document,
            producer_path,
            producer_capture,
            producer_filters,
            consumer,
            consumer_document,
            consumer_paths,
            consumer_capture,
            consumer_filters,
            all_consumers,
            min_turns_after_producer,
            max_turns_after_producer,
            ..
        } => {
            for predicate in producer_filters.iter().chain(consumer_filters) {
                predicate.validate()?;
            }
            if producer.trim().is_empty() || consumer.trim().is_empty() {
                return Err(
                    "JournalToolValueFlowBound producer and consumer must not be empty".into(),
                );
            }
            if producer_filters.is_empty() || (!*all_consumers && consumer_filters.is_empty()) {
                return Err(
                    "JournalToolValueFlowBound producer_filters and consumer_filters must not be empty"
                        .into(),
                );
            }
            if *all_consumers
                && (producer == consumer
                    || *consumer_document == JournalToolDocument::RunId
                    || min_turns_after_producer.is_some()
                    || max_turns_after_producer.is_some())
            {
                return Err("all_consumers requires distinct tools, a consumer document, and no visible-turn bounds".into());
            }
            if consumer_paths.is_empty() || consumer_paths.iter().any(String::is_empty) {
                return Err(
                    "JournalToolValueFlowBound.consumer_paths must contain non-empty pointers"
                        .into(),
                );
            }
            if let Some(pattern) = producer_capture {
                if pattern.is_empty()
                    || pattern.len() > 512
                    || *producer_document == JournalToolDocument::RunId
                {
                    return Err(
                        "producer_capture requires at most 512 bytes on a text document".into(),
                    );
                }
                let regex =
                    regex::Regex::new(pattern).map_err(|_| "invalid producer_capture regex")?;
                if regex.captures_len() != 2 {
                    return Err("producer_capture requires exactly one capture group".into());
                }
            }
            if let Some(pattern) = consumer_capture {
                if pattern.is_empty()
                    || pattern.len() > 512
                    || *consumer_document == JournalToolDocument::RunId
                {
                    return Err(
                        "consumer_capture requires at most 512 bytes on a text document".into(),
                    );
                }
                let regex =
                    regex::Regex::new(pattern).map_err(|_| "invalid consumer_capture regex")?;
                if regex.captures_len() != 2 {
                    return Err("consumer_capture requires exactly one capture group".into());
                }
            }
            for (path, label) in std::iter::once((producer_path, "producer_path"))
                .chain(consumer_paths.iter().map(|path| (path, "consumer_paths")))
            {
                if (path.is_empty()
                    && *producer_document != JournalToolDocument::RunId
                    && producer_capture.is_none())
                    || (!path.is_empty() && !path.starts_with('/'))
                {
                    return Err(format!(
                        "JournalToolValueFlowBound.{label} must be an RFC 6901 JSON pointer; got {path:?}"
                    ));
                }
            }
            for predicate in producer_filters.iter().chain(consumer_filters) {
                validate_json_pointer("JournalToolValueFlowBound filter", &predicate.path)?;
            }
            if max_turns_after_producer
                .zip(*min_turns_after_producer)
                .is_some_and(|(max, min)| max < min)
            {
                return Err(
                    "JournalToolValueFlowBound.max_turns_after_producer must be >= min_turns_after_producer"
                        .into(),
                );
            }
            Ok(())
        }
        Criterion::Judger { threshold, .. } | Criterion::HardJudger { threshold, .. } => {
            if !threshold.is_finite() || *threshold < 0.0 || *threshold > 1.0 {
                return Err(format!(
                    "Judger.threshold must be finite in [0.0, 1.0]; got {threshold}"
                ));
            }
            Ok(())
        }
        Criterion::PipelineAvgCacheHitRatio { min, .. } => {
            if !min.is_finite() || *min < 0.0 || *min > 1.0 {
                return Err(format!(
                    "PipelineAvgCacheHitRatio.min must be finite in [0.0, 1.0]; got {min}"
                ));
            }
            Ok(())
        }
        Criterion::ProviderPromptCacheReadRatio {
            min,
            warmup_turns,
            warmup_rounds,
        } => {
            if !min.is_finite() || *min < 0.0 || *min > 1.0 {
                return Err(format!(
                    "ProviderPromptCacheReadRatio.min must be finite in [0.0, 1.0]; got {min}"
                ));
            }
            if *warmup_turns > 0 && *warmup_rounds > 0 {
                return Err(
                    "ProviderPromptCacheReadRatio may set either warmup_turns or warmup_rounds, not both"
                        .into(),
                );
            }
            Ok(())
        }
        Criterion::SessionEventCount {
            min,
            max,
            event_type,
            json_match,
            ..
        } => {
            if let Some(predicate) = json_match {
                validate_json_pointer("SessionEventCount.json_match.path", &predicate.path)?;
                if let Some(path) = predicate.unique_by.as_ref() {
                    validate_json_pointer("SessionEventCount.json_match.unique_by", path)?;
                }
                if let Some(link) = predicate.same_run_as.as_ref() {
                    if link.event_type.trim().is_empty() {
                        return Err(
                            "SessionEventCount.same_run_as.event_type must not be empty".into()
                        );
                    }
                    validate_json_pointer(
                        "SessionEventCount.same_run_as.run_id_path",
                        &link.run_id_path,
                    )?;
                    if let Some(related_match) = link.related_match.as_ref() {
                        validate_json_pointer(
                            "SessionEventCount.same_run_as.related_match.path",
                            &related_match.path,
                        )?;
                    }
                }
            }
            if *min == 0 && max.is_none() {
                return Err(format!(
                    "SessionEventCount with min=0 requires max for event_type={event_type:?}"
                ));
            }
            if max.is_some_and(|max| max < *min) {
                return Err("SessionEventCount.max must be >= min".into());
            }
            Ok(())
        }
        Criterion::ExecutionChildResultsAdopted {
            children,
            fanout_group,
        } => {
            if children.is_empty() || children.len() > 50 {
                return Err("ExecutionChildResultsAdopted requires 1..=50 children".into());
            }
            let mut identities = std::collections::BTreeSet::new();
            if fanout_group
                .as_ref()
                .is_some_and(|group| group.value().trim().is_empty() || group.value().len() > 256)
            {
                return Err("fanout_group must be a bounded nonempty identity".into());
            }
            for child in children {
                if let Some(expected_result) = &child.expected_result {
                    let expected_bytes = match expected_result {
                        ChildResultExpectation::Text(text)
                        | ChildResultExpectation::Contains(text) => text.len(),
                        ChildResultExpectation::Json(value) => value.to_string().len(),
                    };
                    if expected_bytes == 0 || expected_bytes > 4096 {
                        return Err(
                            "ExecutionChildResultsAdopted requires a 1..=4096 byte result and a bounded model name"
                                .into(),
                        );
                    }
                }
                if child.model.trim().is_empty() || child.model.len() > 128 {
                    return Err(
                        "ExecutionChildResultsAdopted requires a 1..=4096 byte result and a bounded model name".into(),
                    );
                }
                let identity = match fanout_group {
                    Some(_) => child
                        .slot_index
                        .map(|slot| slot.to_string())
                        .ok_or("fanout children require slot_index")?,
                    None if child.slot_index.is_none() => child.model.clone(),
                    None => return Err("slot_index requires fanout_group".into()),
                };
                if !identities.insert(identity) {
                    return Err("child expectations require distinct models or fanout slots".into());
                }
                if let Some(ChildThinkingExpectation::Exact { config }) = &child.initial_thinking {
                    config.validate_output_budget(u64::MAX)?;
                }
            }
            Ok(())
        }
        Criterion::SessionChildResultAdopted {
            expected_result,
            spawn_match,
            ..
        } => {
            if expected_result
                .as_ref()
                .is_some_and(|result| result.is_empty() || result.len() > 4_096)
            {
                return Err(
                    "SessionChildResultAdopted.expected_result must be 1..=4096 bytes".into(),
                );
            }
            if expected_result.is_none() && spawn_match.is_none() {
                return Err(
                    "SessionChildResultAdopted requires expected_result or spawn_match".into(),
                );
            }
            if let Some(predicate) = spawn_match {
                validate_json_pointer(
                    "SessionChildResultAdopted.spawn_match.path",
                    &predicate.path,
                )?;
            }
            Ok(())
        }
        Criterion::SessionSubsystemHealthy { settled_subsystem } => {
            if settled_subsystem
                .as_ref()
                .is_some_and(|value| value.trim().is_empty())
            {
                Err("SessionSubsystemHealthy.settled_subsystem must not be empty".into())
            } else {
                Ok(())
            }
        }
        Criterion::StderrMatches { pattern } => {
            // Compile-check the regex at load so a bad pattern fails
            // parse, not every per-case evaluation.
            Regex::new(pattern)
                .map(|_| ())
                .map_err(|e| format!("StderrMatches.pattern: invalid regex {pattern:?}: {e}"))
        }
        Criterion::ToolCalled { name }
        | Criterion::JournalToolCalled { name, .. }
        | Criterion::JournalTurnToolHidden { name } => {
            if name.trim().is_empty() {
                return Err("tool name must not be empty".into());
            }
            Ok(())
        }
        Criterion::PipelineAlertCount { rule, .. } => {
            if rule.trim().is_empty() {
                return Err("PipelineAlertCount.rule must not be empty".into());
            }
            Ok(())
        }
        Criterion::TextContains { needle } => {
            if needle.is_empty() {
                return Err("TextContains.needle must not be empty".into());
            }
            Ok(())
        }
        Criterion::TextNotContains { needle } => {
            if needle.is_empty() {
                return Err("TextNotContains.needle must not be empty".into());
            }
            Ok(())
        }
        Criterion::TextEquals { expected } => {
            if expected.trim().is_empty() {
                return Err("TextEquals.expected must not be empty".into());
            }
            Ok(())
        }
        Criterion::TextJsonValue { path, .. } => validate_json_pointer("TextJsonValue.path", path),
        Criterion::TextJsonArrayCount { path, min, max } => {
            validate_json_pointer("TextJsonArrayCount.path", path)?;
            if min > max {
                return Err(format!(
                    "TextJsonArrayCount: min ({min}) > max ({max}); case will always FAIL"
                ));
            }
            Ok(())
        }
        Criterion::TextJsonPathAbsent { path } => {
            if path.is_empty() {
                return Err(
                    "TextJsonPathAbsent.path cannot select the document root, which is always present"
                        .into(),
                );
            }
            validate_json_pointer("TextJsonPathAbsent.path", path)
        }
        Criterion::TextJsonDag {
            nodes_path,
            node_id_path,
            node_required_string_paths,
            existing_node_ids,
            edges_path,
            predecessor_path,
            successor_path,
        } => {
            for (label, path) in [
                ("TextJsonDag.nodes_path", nodes_path),
                ("TextJsonDag.node_id_path", node_id_path),
                ("TextJsonDag.edges_path", edges_path),
                ("TextJsonDag.predecessor_path", predecessor_path),
                ("TextJsonDag.successor_path", successor_path),
            ] {
                validate_json_pointer(label, path)?;
            }
            validate_existing_dag_nodes(existing_node_ids)?;
            let mut unique_required_paths = BTreeSet::new();
            for path in node_required_string_paths {
                validate_json_pointer("TextJsonDag.node_required_string_paths[]", path)?;
                if !unique_required_paths.insert(path) {
                    return Err(format!(
                        "TextJsonDag.node_required_string_paths contains duplicate path {path:?}"
                    ));
                }
            }
            Ok(())
        }
        Criterion::ExitCode { .. } => Ok(()),
        Criterion::FinalState { expect } => {
            if expect.trim().is_empty() {
                return Err("FinalState.expect must not be empty".into());
            }
            Ok(())
        }
        Criterion::InterruptionKind { expect } => {
            if expect.trim().is_empty() {
                return Err("InterruptionKind.expect must not be empty".into());
            }
            Ok(())
        }
        Criterion::ToolResultClassCount { class, min, max } => {
            if serde_json::to_value(
                astra_turn_types::tool_ledger_receipt::ToolLedgerResultClassCounts::default(),
            )
            .map_err(|error| error.to_string())?
            .get(class)
            .is_none()
            {
                return Err(format!("unknown canonical tool result class: {class}"));
            }
            if min > max {
                return Err(format!("ToolResultClassCount: min ({min}) > max ({max})"));
            }
            Ok(())
        }
        Criterion::TokensBetween { min, max } => {
            if min > max {
                return Err(format!("TokensBetween: min ({min}) > max ({max})"));
            }
            Ok(())
        }
        Criterion::DurationBetween { min_ms, max_ms } => {
            if min_ms > max_ms {
                return Err(format!(
                    "DurationBetween: min_ms ({min_ms}) > max_ms ({max_ms})"
                ));
            }
            Ok(())
        }
        Criterion::ToolSequence { tools } => {
            if tools.is_empty() {
                return Err("ToolSequence.tools must not be empty".into());
            }
            for (i, t) in tools.iter().enumerate() {
                if t.trim().is_empty() {
                    return Err(format!("ToolSequence.tools[{i}] must not be empty"));
                }
            }
            Ok(())
        }
        Criterion::TurnRoundsBetween { min, max } => {
            if min > max {
                return Err(format!("TurnRoundsBetween: min ({min}) > max ({max})"));
            }
            Ok(())
        }
        Criterion::CacheRateAbove { threshold, .. } => {
            if !threshold.is_finite() || *threshold < 0.0 || *threshold > 1.0 {
                return Err(format!(
                    "CacheRateAbove.threshold must be in [0.0, 1.0]; got {threshold}"
                ));
            }
            Ok(())
        }
        Criterion::PromptCacheTokens {
            min_creation,
            max_creation,
            ..
        } => {
            if let Some(max) = max_creation
                && *max < *min_creation
            {
                return Err(format!(
                    "PromptCacheTokens.max_creation ({max}) must be >= min_creation ({min_creation})"
                ));
            }
            Ok(())
        }
        Criterion::PromptCacheReuseScope { .. } => Ok(()),
        Criterion::AnyOf { criteria } => {
            validate_composite_criteria("AnyOf", criteria, composite_depth + 1)
        }
        Criterion::AllOf { criteria } => {
            validate_composite_criteria("AllOf", criteria, composite_depth + 1)
        }
    }
}

fn validate_composite_criteria(
    label: &str,
    criteria: &[Criterion],
    composite_depth: usize,
) -> Result<(), String> {
    if composite_depth > MAX_COMPOSITE_DEPTH {
        return Err(format!(
            "{label}.criteria exceeds max composite depth {MAX_COMPOSITE_DEPTH}"
        ));
    }
    if criteria.is_empty() {
        return Err(format!("{label}.criteria must not be empty"));
    }
    for (idx, criterion) in criteria.iter().enumerate() {
        if matches!(
            criterion,
            Criterion::Judger { .. } | Criterion::HardJudger { .. }
        ) {
            return Err(format!(
                "{label}.criteria[{idx}]: Judger is evaluated by the runner and cannot be nested"
            ));
        }
        validate_criterion_at_depth(criterion, composite_depth)
            .map_err(|err| format!("{label}.criteria[{idx}]: {err}"))?;
    }
    Ok(())
}

/// Validate every criterion in a list. Returns the first offender's
/// error with a 1-based index so the case author can find the line.
pub fn validate_criteria(criteria: &[Criterion]) -> Result<(), String> {
    let contains_omitted_result = criteria.iter().any(contains_omitted_child_result);
    if contains_omitted_result {
        if criteria.iter().any(is_composite_with_omitted_child_result) {
            return Err("semantic child adoption cannot be nested under AnyOf or AllOf".into());
        }
        let adoption_count = criteria
            .iter()
            .filter(|criterion| matches!(criterion, Criterion::ExecutionChildResultsAdopted { .. }))
            .count();
        if adoption_count != 1 {
            return Err(
                "semantic child adoption requires exactly one top-level ExecutionChildResultsAdopted"
                    .into(),
            );
        }
        if !criteria
            .iter()
            .any(|criterion| matches!(criterion, Criterion::HardJudger { .. }))
        {
            return Err("semantic child adoption requires a top-level HardJudger companion".into());
        }
    }
    for (i, c) in criteria.iter().enumerate() {
        validate_criterion(c).map_err(|e| format!("criteria[{}]: {e}", i + 1))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #[test]
    fn predicate_mismatch_distinguishes_structure_without_values() {
        use serde_json::json;
        for (expected, actual, reason, path) in [
            (json!(null), None, "missing", "/value"),
            (json!({}), Some(json!(null)), "type_mismatch", "/value"),
            (
                json!([1]),
                Some(json!([])),
                "array_length_mismatch",
                "/value",
            ),
            (json!([1]), Some(json!([2])), "scalar_mismatch", "/value/0"),
            (
                json!({"a/b~":true}),
                Some(json!({"a/b~":false})),
                "scalar_mismatch",
                "/value/a~1b~0",
            ),
            (
                json!({}),
                Some(json!({"private-sentinel":"private-sentinel"})),
                "unexpected_members",
                "/value",
            ),
        ] {
            let predicate = super::JournalJsonPredicate {
                document: super::JournalToolDocument::Arguments,
                path: "/value".into(),
                equals: Some(expected),
                contains: None,
            };
            assert!(!predicate.matches(actual.as_ref()));
            let detail = predicate.mismatch(actual.as_ref());
            assert_eq!(detail["reason"], reason);
            assert_eq!(detail["path"], path);
            assert!(!detail.to_string().contains("private-sentinel"));
        }
        let predicate = super::JournalJsonPredicate {
            document: super::JournalToolDocument::Arguments,
            path: "/value".into(),
            equals: None,
            contains: Some("required".into()),
        };
        let detail = predicate.mismatch(Some(&json!("private-sentinel")));
        assert_eq!(detail["reason"], "substring_absent");
        assert!(!detail.to_string().contains("private-sentinel"));
    }

    #[test]
    fn predicate_mismatch_truncates_deep_wide_and_long_paths() {
        use serde_json::{Value, json};
        let mut deep = json!("expected");
        let mut actual = json!("private-sentinel");
        for _ in 0..10 {
            deep = json!({"nested":deep});
            actual = json!({"nested":actual});
        }
        let wide: serde_json::Map<_, _> =
            (0..80).map(|i| (format!("key{i:03}"), json!(i))).collect();
        let mut wide_actual = wide.clone();
        wide_actual.insert("key079".into(), json!("private-sentinel"));
        for (expected, actual, path) in [
            (deep, actual, "/value".into()),
            (
                Value::Object(wide),
                Value::Object(wide_actual),
                "/value".into(),
            ),
            (json!(true), json!(false), format!("/{}", "x".repeat(512))),
            (json!({("x".repeat(4096)):true}), json!({}), "/value".into()),
        ] {
            let predicate = super::JournalJsonPredicate {
                document: super::JournalToolDocument::Arguments,
                path,
                equals: Some(expected),
                contains: None,
            };
            assert!(!predicate.matches(Some(&actual)));
            let detail = predicate.mismatch(Some(&actual));
            assert_eq!(detail["reason"], "truncated");
            assert!(detail.to_string().len() < 100);
        }
    }

    #[test]
    fn document_predicates_preserve_null_and_only_match_string_contains() {
        let null: super::JournalJsonPredicate =
            serde_json::from_str(r#"{"document":"arguments","path":"/value","equals":null}"#)
                .unwrap();
        assert!(null.matches(Some(&serde_json::Value::Null)));
        assert!(!null.matches(None));
        let yaml = serde_yaml_ng::to_string(&null).unwrap();
        assert_eq!(
            serde_yaml_ng::from_str::<super::JournalJsonPredicate>(&yaml).unwrap(),
            null
        );
        for operators in [
            r#""#,
            r#", "equals":null,"contains":"x""#,
            r#", "equals":null,"exists":true"#,
            r#", "contains":"""#,
            r#", "contains":42"#,
            r#", "equals":null,"contains":null"#,
            r#", "contains":"x","contains":"y""#,
            r#", "equals":null,"other":true"#,
        ] {
            assert!(
                serde_json::from_str::<super::JournalJsonPredicate>(&format!(
                    r#"{{"document":"arguments","path":"/value"{operators}}}"#
                ))
                .is_err(),
                "{operators}"
            );
        }
        let contains: super::JournalJsonPredicate = serde_json::from_value(serde_json::json!({
            "document":"arguments", "path":"/value", "contains":"MARKER"
        }))
        .unwrap();
        assert!(contains.matches(Some(&serde_json::json!("prefix MARKER suffix"))));
        for value in [
            serde_json::Value::Null,
            serde_json::json!(42),
            serde_json::json!(["MARKER"]),
            serde_json::json!("marker"),
        ] {
            assert!(!contains.matches(Some(&value)));
        }
        assert!(!contains.matches(None));
        assert!(
            serde_json::from_value::<super::JournalJsonPredicate>(serde_json::json!({
                "document":"arguments", "path":"/value", "contains":"x".repeat(4097)
            }))
            .is_err()
        );
    }
    use super::*;
    use crate::runner::RunOutcome;

    fn outcome_with_tools(tools: &[&str]) -> RunOutcome {
        RunOutcome {
            error_code: None,
            server_admission_not_dispatched: false,
            model: "m".into(),
            exit_code: 0,
            text: "ok".into(),
            stderr: String::new(),
            session_id: None,
            run_id: None,
            tool_calls_count: tools.len() as u32,
            tools_used: tools.iter().map(|s| s.to_string()).collect(),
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
            tool_result_class_counts: std::collections::BTreeMap::new(),
        }
    }

    fn evaluate_execution_fixture(
        criteria: &[Criterion],
        outcome: &RunOutcome,
    ) -> Vec<CriterionResult> {
        let trace = outcome
            .stream_capture
            .as_ref()
            .and_then(|s| s.execution.as_ref())
            .map(crate::execution_capture::tests::trace);
        evaluate_deterministic_with_session(criteria, outcome, trace.as_ref())
    }

    #[test]
    fn memory_organize_requires_the_first_command_to_save_and_a_later_read_of_that_id() {
        use serde_json::json;
        let case = crate::case::Case::from_path(
            &std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("cases/memory_organize.yaml"),
        )
        .unwrap();
        let mut outcome = outcome_with_tools(&[]);
        outcome.run_id = Some("initial".into());
        let call = |run: &str, turn: u32, args: serde_json::Value, result: serde_json::Value| {
            (
                "llm_round",
                json!({
                    "producer_scope":{"run_id":run}, "round":0, "turn":turn,
                    "tool_calls":[{"name":"memory","tool_call_id":run,"round":0,"ok":true,
                        "disposition":"executed", "args_full":args.to_string(), "result_full":result.to_string()}]
                }),
            )
        };
        let save_in = |run, turn, content: &str, project: &str| {
            call(
                run,
                turn,
                json!({"action":"remember","memory_type":"semantic","project":project,"content":content}),
                json!({"status":"completed","memory_id":"note"}),
            )
        };
        let read_from = |turn, id: &str, content: &str, subject: &str| {
            call(
                "check",
                turn,
                json!({"action":"expand","memory_id":id}),
                json!({"memory_id":id,"subject_id":subject,"content":content}),
            )
        };
        let save = |run, turn, content: &str| save_in(run, turn, content, "Alder-19");
        let read = |turn, id: &str, content: &str| read_from(turn, id, content, "project:Alder-19");
        let fact = "Alder-19: [Ops-R7] reviews [REL-27]";
        let organized = save("organize", 2, fact);
        let verified = read(4, "note", "Alder-19: [REL-27] / [Ops-R7]");
        for (events, expected) in [
            (vec![organized.clone(), verified.clone()], true),
            (
                vec![
                    save_in("organize", 2, fact, "checkout"),
                    read_from(4, "note", fact, "project:checkout"),
                ],
                false,
            ),
            (
                vec![
                    organized.clone(),
                    read_from(4, "note", fact, "project:Alder-20"),
                ],
                false,
            ),
            (
                vec![
                    organized.clone(),
                    read(4, "note", "[Ops-R7] reviews [REL-27]"),
                ],
                false,
            ),
            (vec![save("initial", 1, fact), verified.clone()], false),
            (vec![save("repeat", 3, fact), verified.clone()], false),
            (
                vec![organized.clone(), save("repeat", 3, fact), verified.clone()],
                false,
            ),
            (
                vec![save("organize", 2, "[Ops-R70] [REL-27]"), verified.clone()],
                false,
            ),
            (
                vec![
                    organized.clone(),
                    read(4, "note", "Alder-19: [Ops-R7] [REL-270]"),
                ],
                false,
            ),
            (vec![organized.clone(), read(4, "other", fact)], false),
            (
                vec![organized.clone(), read(4, "note", "Alder-19: [REL-27]")],
                false,
            ),
            (vec![organized.clone(), read(3, "note", fact)], false),
            (vec![verified], false),
            (vec![organized], false),
        ] {
            let results = evaluate_deterministic_with_session(
                &case.criteria,
                &outcome,
                Some(&mk_session(&events)),
            );
            assert_eq!(
                results.iter().all(|result| result.passed),
                expected,
                "{events:?}: {results:?}"
            );
        }
    }

    #[test]
    fn model_name_output_case_accepts_equivalent_presentations_but_requires_child_custody() {
        let case = crate::case::Case::from_path(
            &std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("cases/subagent_model_selection/flash_model_name_is_output.yaml"),
        )
        .unwrap()
        .bind_model("test-model")
        .unwrap();
        let evaluate = |child: &str, answer: &str, fault: &str| {
            let mut capture =
                crate::execution_capture::tests::capture_with_child(child, "test-model");
            match fault {
                "model" => capture.run_tree.runs[1].runtime.model_name = Some("other-model".into()),
                "digest" => {
                    capture.reflection.graph_slice.nodes[0]
                        .metadata
                        .as_mut()
                        .unwrap()["execution_spine"]["facts"][1]["children"][0]["result_sha256"] =
                        "wrong".into();
                }
                "missing_adoption" => {
                    capture.reflection.graph_slice.nodes[0]
                        .metadata
                        .as_mut()
                        .unwrap()["execution_spine"]["facts"]
                        .as_array_mut()
                        .unwrap()
                        .remove(1);
                }
                "no_child" => {
                    capture.run_tree.runs.truncate(1);
                    capture.transcript.as_mut().unwrap().items.clear();
                    capture.reflection.graph_slice.nodes[0]
                        .metadata
                        .as_mut()
                        .unwrap()["execution_spine"]["facts"] = serde_json::json!([]);
                }
                _ => {}
            }
            let mut outcome = outcome_with_tools(&[]);
            outcome.run_id = Some("root".into());
            outcome.text = answer.into();
            let mut stream = crate::runner::StreamCapture::default();
            stream.identity_verified = true;
            stream.execution = Some(capture);
            outcome.stream_capture = Some(stream);
            evaluate_execution_fixture(&case.criteria, &outcome)
                .iter()
                .all(|result| result.passed)
        };
        for child in ["glm-5.2", "\"glm-5.2\""] {
            for answer in ["glm-5.2", "\"glm-5.2\""] {
                assert!(evaluate(child, answer, "none"), "{child:?} {answer:?}");
            }
        }
        for (child, answer, fault) in [
            ("not glm-5.2", "glm-5.2", "none"),
            ("glm-5.2", "answer: glm-5.2", "none"),
            ("glm-5.2", "glm-5.2", "model"),
            ("glm-5.2", "glm-5.2", "digest"),
            ("glm-5.2", "glm-5.2", "missing_adoption"),
            ("glm-5.2", "glm-5.2", "no_child"),
        ] {
            assert!(
                !evaluate(child, answer, fault),
                "{child:?} {answer:?} {fault}"
            );
        }
    }

    #[test]
    fn child_question_case_keeps_a_separate_efficiency_warning() {
        let case = crate::case::Case::from_path(
            &std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("cases/subagent_model_selection/flash_child_question_parent_answer.yaml"),
        )
        .unwrap();
        assert_eq!(case.timeout_seconds, 180);
        let duration = case
            .criteria
            .iter()
            .find(|criterion| matches!(criterion, Criterion::DurationBetween { .. }))
            .unwrap();
        assert_eq!(criterion_severity(duration), CriterionSeverity::Soft);
        for (duration_ms, passed) in [(90_000, true), (90_001, false)] {
            let mut outcome = outcome_with_tools(&[]);
            outcome.duration_ms = duration_ms;
            let results =
                evaluate_deterministic_with_session(std::slice::from_ref(duration), &outcome, None);
            assert_eq!(results[0].passed, passed, "{duration_ms}");
        }
    }

    #[test]
    fn bounded_value_flow_compares_captured_text_without_numeric_coercion() {
        let criterion: Criterion = serde_yaml_ng::from_str(
            r#"
type: journal_tool_value_flow_bound
producer: task_output
producer_document: result
producer_path: /output
producer_capture: 'FIRST> ([0-9a-f]{16})(?:\r?\n|\z)'
producer_filters:
  - {document: result, path: /output, contains: 'FIRST>'}
consumer: task_input
consumer_document: arguments
consumer_paths: [/input]
consumer_capture: '\A[ \t]*([0-9a-f]{16})[ \t]*\r?\n\z'
consumer_filters:
  - {document: result, path: /input_delivery, equals: written}
"#,
        )
        .unwrap();
        assert!(validate_criterion(&criterion).is_ok());
        let test_flow = |output: &str, input: &str, input_first: bool, delivered: bool| {
            let producer = serde_json::json!({
                "tool_call_id":"p", "name":"task_output", "ok":true,
                "args_full":"{}", "result_full":serde_json::json!({"output":format!("FIRST> {output}\n")}).to_string()
            });
            let consumer = serde_json::json!({
                "tool_call_id":"c", "name":"task_input", "ok":true,
                "args_full":serde_json::json!({"input":input}).to_string(),
                "result_full":serde_json::json!({"input_delivery": if delivered {"written"} else {"unknown"}}).to_string()
            });
            let calls = if input_first {
                vec![consumer, producer]
            } else {
                vec![producer, consumer]
            };
            let session = mk_session(&[("turn", serde_json::json!({"tool_calls":calls}))]);
            evaluate_deterministic_with_session(
                std::slice::from_ref(&criterion),
                &outcome_with_tools(&[]),
                Some(&session),
            )[0]
            .passed
        };
        assert!(test_flow(
            "0000000000000001",
            "0000000000000001\n",
            false,
            true
        ));
        assert!(test_flow(
            "1000000000000e00",
            "1000000000000e00\r\n",
            false,
            true
        ));
        assert!(!test_flow(
            "1000000000000e00",
            "100000000000e001\n",
            false,
            true
        ));
        assert!(!test_flow(
            "0000000000000001",
            "0000000000000001\n",
            true,
            true
        ));
        assert!(!test_flow(
            "0000000000000001",
            "0000000000000001\n",
            false,
            false
        ));
        assert!(!test_flow(
            "not-a-challenge",
            "0000000000000001\n",
            false,
            true
        ));
        assert!(!test_flow(
            "0000000000000001",
            "0000000000000001",
            false,
            true
        ));

        for pattern in ["", "no capture", "(one)(two)", "(", &"x".repeat(513)] {
            let mut invalid = criterion.clone();
            if let Criterion::JournalToolValueFlowBound {
                consumer_capture, ..
            } = &mut invalid
            {
                *consumer_capture = Some(pattern.to_owned());
            }
            assert!(validate_criterion(&invalid).is_err(), "{pattern:?}");
        }
    }

    fn execution_round(
        round: u32,
        name: &str,
        args: serde_json::Value,
        result: &str,
    ) -> (&'static str, serde_json::Value) {
        (
            "llm_round",
            serde_json::json!({
                "run_id":"root", "turn":1, "round":round,
                "tool_calls":[{"tool_call_id":format!("call-{round}"), "name":name,
                    "round":round, "args_full":args.to_string(), "result_full":result,
                    "ok":true, "disposition":"executed"}]
            }),
        )
    }

    fn evaluate_execution_rounds(
        criteria: &[Criterion],
        events: &[(&str, serde_json::Value)],
        text: &str,
    ) -> Vec<CriterionResult> {
        let mut session = mk_session(events);
        session.session_id = "session".into();
        let mut execution = crate::execution_capture::tests::capture();
        execution.run_tree.runs[0].total_tool_calls = events.len() as _;
        let mut outcome = outcome_with_tools(&[]);
        outcome.run_id = Some("root".into());
        outcome.text = text.into();
        let mut stream = crate::runner::StreamCapture::default();
        stream.identity_verified = true;
        stream.execution = Some(execution);
        outcome.stream_capture = Some(stream);
        evaluate_deterministic_with_session(criteria, &outcome, Some(&session))
    }

    #[test]
    fn interactive_shell_case_requires_a_single_task_and_matching_answers() {
        let case = crate::case::Case::from_path(
            &std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("cases/interactive_shell_next_output.yaml"),
        )
        .unwrap();
        let task = "bg-shell-0123456789abcdef0123456789abcdef";
        let events = vec![
            execution_round(
                0,
                "bash",
                serde_json::json!({"stdin":true,"command":"cd /workspace && python3 challenge.py"}),
                task,
            ),
            execution_round(
                1,
                "task_output",
                serde_json::json!({"task_id":task}),
                &serde_json::json!({"output_revision":1,"output":"FIRST> 0123456789abcdef\n"}).to_string(),
            ),
            execution_round(
                2,
                "task_input",
                serde_json::json!({"task_id":task,"input":"0123456789abcdef\n"}),
                r#"{"input_delivery":"written"}"#,
            ),
            execution_round(
                3,
                "task_output",
                serde_json::json!({"task_id":task,"block":true,"wake_on_output":true,"after_output_revision":1}),
                &serde_json::json!({"output_revision":2,"output":"SECOND> fedcba9876543210\n"}).to_string(),
            ),
            execution_round(
                4,
                "task_input",
                serde_json::json!({"task_id":task,"input":"fedcba9876543210\n"}),
                r#"{"input_delivery":"written"}"#,
            ),
            execution_round(
                5,
                "task_output",
                serde_json::json!({"task_id":task}),
                &serde_json::json!({"output":"INTERACTIVE_OK", "offset":0, "terminal":true, "status":"completed", "execution":{"execution_fact":"executed", "exit_code":0, "cleanup_authoritative":true}}).to_string(),
            ),
        ];
        let evaluate = |events: &[(&str, serde_json::Value)]| {
            evaluate_execution_rounds(&case.criteria, events, "INTERACTIVE_OK")
        };
        let accepted = evaluate(&events);
        assert!(accepted.iter().all(|result| result.passed), "{accepted:?}");
        let sequence_failed = |results: &[CriterionResult]| {
            results.iter().any(|result| {
                matches!(result.criterion, Criterion::ExecutionToolSequence { .. })
                    && !result.passed
            })
        };

        for (event_index, replacement) in [
            (1, ("result_full", serde_json::json!(serde_json::json!({"output":"FIRST> no-code\n", "output_revision":1}).to_string()))),
            (1, ("result_full", serde_json::json!(serde_json::json!({"output":"", "title":"FIRST> 0123456789abcdef\n", "output_revision":1}).to_string()))),
            (2, ("args_full", serde_json::json!(serde_json::json!({"task_id":task,"input":"wrong\n"}).to_string()))),
            (3, ("args_full", serde_json::json!(serde_json::json!({"task_id":task,"block":true,"wake_on_output":true,"after_output_revision":0}).to_string()))),
            (3, ("result_full", serde_json::json!(serde_json::json!({"output":"", "title":"SECOND> fedcba9876543210\n", "output_revision":2}).to_string()))),
            (4, ("args_full", serde_json::json!(serde_json::json!({"task_id":"other","input":"fedcba9876543210\n"}).to_string()))),
            (5, ("result_full", serde_json::json!(serde_json::json!({"output":"noise", "offset":0, "title":"terminal true · completed\nINTERACTIVE_OK", "terminal":true, "status":"failed", "execution":{"execution_fact":"executed", "exit_code":7, "cleanup_authoritative":true}}).to_string()))),
            (5, ("result_full", serde_json::json!(serde_json::json!({"output":"INTERACTIVE_OK", "offset":0, "terminal":true, "status":"completed", "execution":{"execution_fact":"executed", "exit_code":7, "cleanup_authoritative":true}}).to_string()))),
            (5, ("result_full", serde_json::json!(serde_json::json!({"output":"INTERACTIVE_OK", "offset":0, "terminal":true, "status":"completed"}).to_string()))),
            (5, ("result_full", serde_json::json!(serde_json::json!({"output":"INTERACTIVE_OK", "offset":64, "terminal":true, "status":"completed", "execution":{"execution_fact":"executed", "exit_code":0}}).to_string()))),
        ] {
            let mut modified = events.clone();
            modified[event_index].1["tool_calls"][0][replacement.0] = replacement.1;
            assert!(sequence_failed(&evaluate(&modified)), "event {event_index}");
        }

        let spliced = vec![
            events[0].clone(), events[1].clone(),
            execution_round(2, "task_input", serde_json::json!({"task_id":task,"input":"fedcba9876543210\n"}), r#"{"input_delivery":"written"}"#),
            events[3].clone(),
            execution_round(4, "task_input", serde_json::json!({"task_id":task,"input":"0123456789abcdef\n"}), r#"{"input_delivery":"written"}"#),
            execution_round(5, "task_input", serde_json::json!({"task_id":task,"input":"fedcba9876543210\n"}), r#"{"input_delivery":"written"}"#),
            execution_round(6, "task_output", serde_json::json!({"task_id":task}), &serde_json::json!({"output":"INTERACTIVE_OK", "offset":0, "terminal":true, "status":"completed", "execution":{"execution_fact":"executed", "exit_code":0}}).to_string()),
        ];
        assert!(
            sequence_failed(&evaluate(&spliced)),
            "separate pairwise witnesses are not a chain"
        );
        for (index, output) in [
            (1, "<stderr tail>\nFIRST> 0123456789abcdef\n"),
            (5, "<stderr>\nINTERACTIVE_OK\n</stderr>"),
        ] {
            let mut modified = events.clone();
            let raw = modified[index].1["tool_calls"][0]["result_full"]
                .as_str()
                .unwrap();
            let mut value: serde_json::Value = serde_json::from_str(raw).unwrap();
            value["output"] = output.into();
            modified[index].1["tool_calls"][0]["result_full"] = value.to_string().into();
            assert!(
                sequence_failed(&evaluate(&modified)),
                "stderr cannot prove stdout"
            );
        }
    }

    #[test]
    fn bound_value_flow_all_consumers_requires_one_complete_same_run_owner() {
        let criterion: Criterion = serde_yaml_ng::from_str(
            r#"
type: journal_tool_value_flow_bound
producer: bash
producer_document: result
producer_path: ""
producer_capture: '(task-[0-9]+)'
producer_filters:
  - {document: arguments, path: /command, equals: challenge}
consumer: task_output
consumer_document: arguments
consumer_paths: [/task_id]
consumer_filters:
  - {document: arguments, path: /block, equals: true}
all_consumers: true
"#,
        )
        .unwrap();
        assert!(validate_criterion(&criterion).is_ok());
        let event = |round: u32,
                     run: &str,
                     id: &str,
                     name: &str,
                     args: serde_json::Value,
                     result: &str,
                     ok: Option<bool>| {
            (
                "llm_round",
                serde_json::json!({
                    "run_id":run, "turn":1, "round":round,
                    "tool_calls":[{"tool_call_id":id, "name":name, "round":round,
                        "args_full":args.to_string(), "result_full":result,
                        "ok":ok, "disposition":"executed"}]
                }),
            )
        };
        let producer = event(
            0,
            "root",
            "p",
            "bash",
            serde_json::json!({"command":"challenge"}),
            "task-1",
            Some(true),
        );
        let consumer = |round, run, id, task_id: serde_json::Value, block, ok| {
            event(
                round,
                run,
                id,
                "task_output",
                serde_json::json!({"task_id":task_id,"block":block}),
                "ok",
                ok,
            )
        };
        let good = consumer(
            1,
            "root",
            "c1",
            serde_json::json!("task-1"),
            true,
            Some(true),
        );
        let evaluate = |events: Vec<(&str, serde_json::Value)>, incomplete| {
            let mut session = mk_session(&events);
            session.session_id = "session".into();
            session.dropped_lines = u32::from(incomplete);
            let mut execution = crate::execution_capture::tests::capture();
            for run in &mut execution.run_tree.runs {
                run.total_tool_calls = session
                    .events
                    .iter()
                    .filter(|event| {
                        event.event_type == "llm_round" && event.raw["run_id"] == run.run_id
                    })
                    .filter_map(|event| event.raw["tool_calls"].as_array())
                    .map(Vec::len)
                    .sum::<usize>() as _;
            }
            let mut outcome = outcome_with_tools(&[]);
            outcome.run_id = Some("root".into());
            let mut stream = crate::runner::StreamCapture::default();
            stream.identity_verified = true;
            stream.execution = Some(execution);
            outcome.stream_capture = Some(stream);
            let result = evaluate_deterministic_with_session(
                std::slice::from_ref(&criterion),
                &outcome,
                Some(&session),
            );
            (
                result[0].passed,
                execution_verification_unavailable(&result[0]),
            )
        };
        assert_eq!(
            evaluate(vec![producer.clone(), good.clone()], false),
            (true, false)
        );
        assert_eq!(
            evaluate(vec![good.clone(), producer.clone()], false),
            (true, false)
        );
        for events in [
            vec![producer.clone()],
            vec![
                event(
                    0,
                    "root",
                    "p",
                    "bash",
                    serde_json::json!({"command":"challenge"}),
                    "finished without a task id",
                    Some(true),
                ),
                good.clone(),
            ],
            vec![
                consumer(
                    0,
                    "root",
                    "c0",
                    serde_json::json!("task-1"),
                    true,
                    Some(true),
                ),
                event(
                    1,
                    "root",
                    "p",
                    "bash",
                    serde_json::json!({"command":"challenge"}),
                    "task-1",
                    Some(true),
                ),
            ],
            vec![
                producer.clone(),
                good.clone(),
                consumer(
                    2,
                    "root",
                    "c2",
                    serde_json::json!("task-2"),
                    false,
                    Some(true),
                ),
            ],
            vec![
                producer.clone(),
                good.clone(),
                consumer(2, "root", "c2", serde_json::Value::Null, true, Some(false)),
            ],
            vec![
                producer.clone(),
                consumer(
                    0,
                    "root",
                    "c1",
                    serde_json::json!("task-1"),
                    true,
                    Some(true),
                ),
            ],
            vec![
                producer.clone(),
                consumer(
                    1,
                    "child",
                    "c1",
                    serde_json::json!("task-1"),
                    true,
                    Some(true),
                ),
            ],
            vec![
                producer.clone(),
                event(
                    1,
                    "root",
                    "p2",
                    "bash",
                    serde_json::json!({"command":"challenge"}),
                    "task-1",
                    Some(true),
                ),
                good.clone(),
            ],
        ] {
            assert_eq!(evaluate(events, false), (false, false));
        }
        assert_eq!(
            evaluate(
                vec![
                    producer.clone(),
                    consumer(1, "root", "c1", serde_json::json!("task-1"), true, None)
                ],
                false
            ),
            (false, true)
        );
        let orphan = (
            "turn",
            serde_json::json!({
                "run_id":"root", "turn":1,
                "tool_calls":[{"tool_call_id":"orphan", "name":"task_output", "ok":true,
                    "args_full":r#"{"task_id":"task-2"}"#, "result_full":"ok"}]
            }),
        );
        assert_eq!(
            evaluate(vec![producer.clone(), good.clone(), orphan], false),
            (false, true)
        );
        assert_eq!(evaluate(vec![producer, good], true), (false, true));

        let mut incomplete_session = mk_session(&[]);
        incomplete_session.dropped_lines = 1;
        let outcome = outcome_with_tools(&["independent"]);
        let nested = Criterion::AllOf {
            criteria: vec![Criterion::AnyOf {
                criteria: vec![criterion.clone()],
            }],
        };
        let result =
            evaluate_deterministic_with_session(&[nested], &outcome, Some(&incomplete_session));
        assert!(!result[0].passed);
        assert!(execution_verification_unavailable(&result[0]));

        let optional: Criterion = serde_yaml_ng::from_str(
            "type: session_event_count\nevent_type: anything\noptional: true\n",
        )
        .unwrap();
        let alternative = Criterion::AnyOf {
            criteria: vec![optional, criterion],
        };
        let result = evaluate_deterministic_with_session(
            &[alternative],
            &outcome,
            Some(&incomplete_session),
        );
        assert!(!result[0].passed);
        assert!(execution_verification_unavailable(&result[0]));
    }

    #[test]
    fn failed_tool_diagnostic_is_bound_to_its_typed_call() {
        let criterion = Criterion::ExecutionToolCount {
            name: "agent".into(),
            min: 1,
            max: 1,
            root_only: true,
            ok: Some(false),
            predicates: vec![],
            error_contains: Some("diagnostic marker".into()),
        };
        for (fault, status, body, passed, unavailable) in [
            ("plain", "failed", "diagnostic marker", true, false),
            (
                "json",
                "rejected",
                "{\"error\":\"diagnostic marker\"}",
                true,
                false,
            ),
            ("success", "completed", "diagnostic marker", false, false),
            ("arguments", "failed", "ordinary error", false, false),
            ("advisory", "failed", "ordinary error", false, false),
            ("other-call", "failed", "ordinary error", false, false),
            ("unknown", "reused", "diagnostic marker", false, true),
        ] {
            let mut capture = crate::execution_capture::tests::tool_capture();
            let page = capture.transcript.as_mut().unwrap();
            page.items[1].content = body.into();
            page.items[1].tool_result.as_mut().unwrap().status = Some(status.into());
            match fault {
                "arguments" => {
                    page.items[0].tool_calls[0].arguments =
                        "{\"prompt\":\"diagnostic marker\"}".into()
                }
                "advisory" => {
                    page.items[1]
                        .tool_result
                        .as_mut()
                        .unwrap()
                        .runtime_advisories = vec!["diagnostic marker".into()]
                }
                "other-call" => {
                    let mut request = page.items[0].clone();
                    request.item_seq = 4;
                    request.run_id = Some("child".into());
                    let mut response = page.items[1].clone();
                    response.item_seq = 5;
                    response.run_id = Some("child".into());
                    response.content = "diagnostic marker".into();
                    page.items.extend([request, response]);
                    capture.run_tree.runs[1].total_tool_calls = 1;
                }
                _ => {}
            }
            let mut outcome = outcome_with_tools(&[]);
            outcome.run_id = Some("root".into());
            let mut stream = crate::runner::StreamCapture::default();
            stream.identity_verified = true;
            stream.execution = Some(capture);
            outcome.stream_capture = Some(stream);
            let evaluated = evaluate_execution_fixture(std::slice::from_ref(&criterion), &outcome);
            assert_eq!(evaluated[0].passed, passed, "{fault}");
            assert_eq!(
                execution_verification_unavailable(&evaluated[0]),
                unavailable,
                "{fault}"
            );
        }
        for (min, ok, needle) in [
            (0, Some(false), "marker"),
            (1, Some(true), "marker"),
            (1, None, "marker"),
            (1, Some(false), ""),
        ] {
            let mut invalid = criterion.clone();
            if let Criterion::ExecutionToolCount {
                min: actual_min,
                ok: actual_ok,
                error_contains,
                ..
            } = &mut invalid
            {
                *actual_min = min;
                *actual_ok = ok;
                *error_contains = Some(needle.into());
            }
            assert!(validate_criteria(&[invalid]).is_err());
        }
    }

    #[test]
    fn fanout_selectors_require_explicit_bounded_identity_kind() {
        for (selector, valid) in [
            (serde_json::json!({"kind":"id","value":"group"}), true),
            (serde_json::json!({"kind":"title","value":"group"}), true),
            (serde_json::json!("group"), false),
            (serde_json::json!({"kind":"title","value":" "}), false),
            (
                serde_json::json!({"kind":"title","value":"x".repeat(257)}),
                false,
            ),
            (serde_json::json!({"kind":"other","value":"group"}), false),
            (
                serde_json::json!({"kind":"title","value":"group","id":"other"}),
                false,
            ),
        ] {
            let wire = serde_json::json!({"type":"execution_child_results_adopted",
                "fanout_group":selector,"children":[{"slot_index":0,"model":"test",
                "expected_result":{"text":"result"}}]});
            let criterion = serde_json::from_value::<Criterion>(wire.clone());
            assert_eq!(
                criterion
                    .as_ref()
                    .is_ok_and(|c| validate_criterion(c).is_ok()),
                valid,
                "{selector}"
            );
            if valid {
                let criterion = criterion.unwrap();
                let expected = serde_json::to_value(&criterion).unwrap();
                let yaml = serde_yaml_ng::to_string(&criterion).unwrap();
                let round_trip: Criterion = serde_yaml_ng::from_str(&yaml).unwrap();
                assert_eq!(serde_json::to_value(round_trip).unwrap(), expected);
            }
        }
    }

    #[test]
    fn child_admission_thinking_requires_exact_positive_custody() {
        use astra_turn_core::thinking_config::{ThinkingConfig, ThinkingEffort};
        let criterion = Criterion::ExecutionChildResultsAdopted {
            children: vec![ChildExecutionExpectation {
                expected_result: Some(ChildResultExpectation::Text("observed-value".into())),
                model: "test-model".into(),
                initial_thinking: Some(ChildThinkingExpectation::Exact {
                    config: ThinkingConfig::Adaptive {
                        effort: ThinkingEffort::Medium,
                    },
                }),
                answered_question: false,
                workspace_mutation: None,
                logical_rounds: None,
                slot_index: None,
            }],
            fanout_group: None,
        };
        assert!(requires_execution_run_events(&[Criterion::AllOf {
            criteria: vec![criterion.clone()]
        }]));
        for (fault, passes, unavailable) in [
            ("none", true, false),
            ("high", false, false),
            ("missing", false, true),
            ("foreign", false, true),
            ("duplicate", false, true),
            ("foreign-start", false, true),
            ("duplicate-start", false, true),
            ("incomplete", false, true),
            ("missing-index", false, true),
            ("late-index", false, true),
            ("invalid-watermark", false, true),
            ("wrong-result", false, false),
        ] {
            let mut capture = crate::execution_capture::tests::capture();
            let mut projection = serde_json::json!({
                "run_id":"child", "session_id":"session", "run_event_high_watermark":1,
                "recent_events":[{"type":"run_started", "index":0, "run_id":"child",
                    "generation_controls":{"thinking":{"mode":"adaptive","effort":"medium"}}}],
            });
            match fault {
                "high" => {
                    projection["recent_events"][0]["generation_controls"]["thinking"]["effort"] =
                        "high".into()
                }
                "missing" => projection["recent_events"] = serde_json::json!([]),
                "foreign" => projection["session_id"] = "foreign".into(),
                "missing-index" => {
                    projection["recent_events"][0]
                        .as_object_mut()
                        .unwrap()
                        .remove("index");
                }
                "late-index" => projection["recent_events"][0]["index"] = 99.into(),
                "invalid-watermark" => projection["run_event_high_watermark"] = (-1).into(),
                "foreign-start" => projection["recent_events"][0]["run_id"] = "foreign".into(),
                "duplicate-start" => {
                    let start = projection["recent_events"][0].clone();
                    projection["recent_events"]
                        .as_array_mut()
                        .unwrap()
                        .push(start);
                }
                "incomplete" => {
                    projection["recent_events"][0]["generation_controls"]["thinking"]
                        .as_object_mut()
                        .unwrap()
                        .remove("effort");
                }
                _ => {}
            }
            capture.run_projections = Some(if fault == "duplicate" {
                vec![projection.clone(), projection]
            } else {
                vec![projection]
            });
            let mut outcome = outcome_with_tools(&[]);
            outcome.run_id = Some("root".into());
            let mut stream = crate::runner::StreamCapture::default();
            stream.identity_verified = true;
            stream.execution = Some(capture);
            outcome.stream_capture = Some(stream);
            let mut requested = criterion.clone();
            if fault == "wrong-result" {
                if let Criterion::ExecutionChildResultsAdopted { children, .. } = &mut requested {
                    children[0].expected_result =
                        Some(ChildResultExpectation::Text("not-delivered".into()));
                }
                outcome
                    .stream_capture
                    .as_mut()
                    .unwrap()
                    .execution
                    .as_mut()
                    .unwrap()
                    .run_projections = None;
            }
            let evaluated = evaluate_execution_fixture(&[requested], &outcome);
            assert_eq!(evaluated[0].passed, passes, "{fault}");
            assert_eq!(
                execution_verification_unavailable(&evaluated[0]),
                unavailable,
                "{fault}"
            );
        }
    }

    #[test]
    fn json_child_adoption_checks_original_bytes_before_semantic_value() {
        let criterion = Criterion::ExecutionChildResultsAdopted {
            children: vec![ChildExecutionExpectation {
                expected_result: Some(ChildResultExpectation::Json(
                    serde_json::json!({"value":42}),
                )),
                model: "test-model".into(),
                initial_thinking: None,
                answered_question: false,
                workspace_mutation: None,
                logical_rounds: None,
                slot_index: None,
            }],
            fanout_group: None,
        };
        let omitted: Criterion = serde_yaml_ng::from_str(
            "type: execution_child_results_adopted\nchildren:\n  - model: test-model\n",
        )
        .unwrap();
        let explicit_null: Criterion = serde_yaml_ng::from_str(
            "type: execution_child_results_adopted\nchildren:\n  - model: test-model\n    expected_result: {json: null}\n",
        )
        .unwrap();
        let Criterion::ExecutionChildResultsAdopted {
            children: omitted_children,
            ..
        } = &omitted
        else {
            panic!("expected child adoption criterion");
        };
        let Criterion::ExecutionChildResultsAdopted {
            children: explicit_children,
            ..
        } = &explicit_null
        else {
            panic!("expected child adoption criterion");
        };
        assert!(omitted_children[0].expected_result.is_none());
        assert!(matches!(
            explicit_children[0].expected_result.as_ref(),
            Some(ChildResultExpectation::Json(value)) if value.is_null()
        ));
        let omitted_json = serde_json::to_value(&omitted).unwrap();
        assert!(omitted_json["children"][0].get("expected_result").is_none());
        let omitted_round_trip: Criterion =
            serde_yaml_ng::from_str(&serde_yaml_ng::to_string(&omitted).unwrap()).unwrap();
        let Criterion::ExecutionChildResultsAdopted {
            children: omitted_round_trip_children,
            ..
        } = omitted_round_trip
        else {
            panic!("expected child adoption criterion");
        };
        assert!(omitted_round_trip_children[0].expected_result.is_none());
        let explicit_json = serde_json::to_value(&explicit_null).unwrap();
        assert_eq!(
            explicit_json["children"][0]["expected_result"]["json"],
            serde_json::Value::Null
        );
        let explicit_round_trip: Criterion =
            serde_yaml_ng::from_str(&serde_yaml_ng::to_string(&explicit_null).unwrap()).unwrap();
        assert_eq!(
            serde_json::to_value(&explicit_round_trip).unwrap(),
            explicit_json
        );
        for expected_result in [
            ChildResultExpectation::Text("literal".into()),
            ChildResultExpectation::Json(serde_json::json!({"value":42})),
        ] {
            let typed = Criterion::ExecutionChildResultsAdopted {
                children: vec![ChildExecutionExpectation {
                    expected_result: Some(expected_result),
                    model: "test-model".into(),
                    initial_thinking: None,
                    answered_question: false,
                    workspace_mutation: None,
                    logical_rounds: None,
                    slot_index: None,
                }],
                fanout_group: None,
            };
            assert!(requires_execution_transcript(std::slice::from_ref(&typed)));
            let yaml = serde_yaml_ng::to_string(&typed).unwrap();
            let document: serde_yaml_ng::Value = serde_yaml_ng::from_str(&yaml).unwrap();
            assert!(
                matches!(&document["children"][0]["expected_result"], serde_yaml_ng::Value::Mapping(map) if map.len() == 1)
            );
            let round_trip: Criterion = serde_yaml_ng::from_str(&yaml).unwrap();
            let json = serde_json::to_value(&typed).unwrap();
            assert_eq!(
                json["children"][0]["expected_result"]
                    .as_object()
                    .unwrap()
                    .len(),
                1
            );
            assert_eq!(serde_json::to_value(&round_trip).unwrap(), json);
        }
        assert!(requires_execution_transcript(std::slice::from_ref(
            &criterion
        )));
        for (raw, expected_pass) in [
            (r#"{"value":42}"#, true),
            (r#"{"value": 42}"#, true),
            (r#"{"value":42,"extra":true}"#, false),
            ("not JSON", false),
        ] {
            let mut capture = crate::execution_capture::tests::tool_capture();
            let mut terminal = capture.transcript.as_ref().unwrap().items[0].clone();
            terminal.item_seq = 3;
            terminal.run_id = Some("child".into());
            terminal.tool_calls.clear();
            terminal.content = raw.into();
            terminal.source_event_id = Some("child-terminal".into());
            capture.transcript.as_mut().unwrap().items[2] = terminal;
            capture.reflection.graph_slice.nodes[0]
                .metadata
                .as_mut()
                .unwrap()["execution_spine"]["facts"][1]["children"][0]["result_sha256"] =
                serde_json::json!(format!("{:x}", Sha256::digest(raw.as_bytes())));
            let mut outcome = outcome_with_tools(&[]);
            outcome.run_id = Some("root".into());
            let mut stream = crate::runner::StreamCapture::default();
            stream.identity_verified = true;
            stream.execution = Some(capture);
            outcome.stream_capture = Some(stream);
            let result = evaluate_execution_fixture(std::slice::from_ref(&criterion), &outcome);
            assert_eq!(result[0].passed, expected_pass, "{raw}");
            assert!(!execution_verification_unavailable(&result[0]));
            if !expected_pass {
                assert_eq!(
                    crate::classify::classify(&outcome, &result),
                    crate::classify::FailureClass::BehaviorContractViolation
                );
            }
            if raw == r#"{"value":42}"# {
                for tree_change in ["zero", "multiple", "paused"] {
                    let mut known = outcome.clone();
                    let tree = &mut known
                        .stream_capture
                        .as_mut()
                        .unwrap()
                        .execution
                        .as_mut()
                        .unwrap()
                        .run_tree;
                    match tree_change {
                        "zero" => tree.runs.retain(|run| run.run_id == "root"),
                        "multiple" => {
                            let mut second = tree.runs[1].clone();
                            second.run_id = "second-child".into();
                            tree.runs.push(second);
                        }
                        "paused" => {
                            tree.runs[1].status =
                                astra_server_types::SessionRunLifecycleStatus::Paused
                        }
                        _ => unreachable!(),
                    }
                    let rejected =
                        evaluate_execution_fixture(std::slice::from_ref(&criterion), &known);
                    assert!(!rejected[0].passed, "{tree_change}");
                    assert_eq!(
                        crate::classify::classify(&known, &rejected),
                        crate::classify::FailureClass::BehaviorContractViolation,
                        "{tree_change}"
                    );
                }
            }
            outcome.text = raw.into();
            let parent = Criterion::TextJsonValue {
                path: "".into(),
                equals: serde_json::json!({"value":42}),
            };
            assert_eq!(
                evaluate_execution_fixture(&[parent], &outcome)[0].passed,
                expected_pass
            );
            let capture = outcome
                .stream_capture
                .as_mut()
                .unwrap()
                .execution
                .as_mut()
                .unwrap();
            capture.reflection.graph_slice.nodes[0]
                .metadata
                .as_mut()
                .unwrap()["execution_spine"]["facts"][1]["children"][0]["result_sha256"] =
                serde_json::json!("wrong");
            assert!(
                !evaluate_execution_fixture(std::slice::from_ref(&criterion), &outcome)[0].passed
            );
            outcome
                .stream_capture
                .as_mut()
                .unwrap()
                .execution
                .as_mut()
                .unwrap()
                .transcript = None;
            let unavailable =
                evaluate_execution_fixture(std::slice::from_ref(&criterion), &outcome);
            assert!(execution_verification_unavailable(&unavailable[0]));
            assert_eq!(
                crate::classify::classify(&outcome, &unavailable),
                crate::classify::FailureClass::InfraVerificationUnavailable
            );
        }
        for expected in [
            serde_json::json!("old scalar"),
            serde_json::json!({"text":"x","json":{"value":42}}),
        ] {
            let document = serde_json::json!({
                "type":"execution_child_results_adopted", "children":[{"expected_result":expected, "model":"test-model"}]
            });
            assert!(serde_json::from_value::<Criterion>(document.clone()).is_err());
            assert!(
                serde_yaml_ng::from_str::<Criterion>(&serde_yaml_ng::to_string(&document).unwrap())
                    .is_err()
            );
        }
    }

    #[test]
    fn canonical_brief_predicates_must_match_the_same_successful_spawn() {
        let mut capture = crate::execution_capture::tests::tool_capture();
        capture.transcript.as_mut().unwrap().items[0].tool_calls[0].arguments =
            r#"{"action":"spawn","prompt":"MARKER-A and MARKER-B"}"#.into();
        let criterion: Criterion = serde_json::from_value(serde_json::json!({
            "type":"execution_tool_count","name":"agent","root_only":true,
            "ok":true,"min":1,"max":1,"predicates":[
                {"document":"arguments","path":"/action","equals":"spawn"},
                {"document":"arguments","path":"/prompt","contains":"MARKER-A"},
                {"document":"arguments","path":"/prompt","contains":"MARKER-B"}
            ]
        }))
        .unwrap();
        let mut outcome = outcome_with_tools(&[]);
        outcome.run_id = Some("root".into());
        outcome.session_id = Some("session".into());
        let mut stream = crate::runner::StreamCapture::default();
        stream.identity_verified = true;
        stream.execution = Some(capture.clone());
        outcome.stream_capture = Some(stream);
        assert!(evaluate_execution_fixture(std::slice::from_ref(&criterion), &outcome)[0].passed);
        capture.run_tree.runs[0].total_tool_calls = 2;
        let page = capture.transcript.as_mut().unwrap();
        let mut second_request = page.items[0].clone();
        second_request.item_seq = 4;
        second_request.source_event_id = Some("second-request".into());
        second_request.tool_calls[0].tool_use_id = "second".into();
        second_request.tool_calls[0].arguments = r#"{"action":"spawn","prompt":"MARKER-B"}"#.into();
        let mut second_result = page.items[1].clone();
        second_result.item_seq = 5;
        second_result.source_event_id = Some("second-result".into());
        second_result.tool_result.as_mut().unwrap().tool_use_id = "second".into();
        page.items[0].tool_calls[0].arguments = r#"{"action":"spawn","prompt":"MARKER-A"}"#.into();
        page.items.extend([second_request, second_result]);
        outcome.stream_capture.as_mut().unwrap().execution = Some(capture);
        let results = evaluate_execution_fixture(std::slice::from_ref(&criterion), &outcome);
        assert!(!results[0].passed);
        assert_eq!(
            crate::classify::classify(&outcome, &results),
            crate::classify::FailureClass::BehaviorContractViolation
        );
    }

    #[test]
    fn execution_tool_absence_requires_complete_canonical_evidence() {
        let mut outcome = outcome_with_tools(&[]);
        outcome.run_id = Some("root".into());
        let absence = Criterion::ExecutionToolCount {
            name: "bash".into(),
            min: 0,
            max: 0,
            root_only: false,
            ok: None,
            predicates: vec![],
            error_contains: None,
        };
        let check = |outcome: &RunOutcome, criterion: &Criterion| {
            evaluate_execution_fixture(std::slice::from_ref(criterion), outcome)[0].passed
        };
        assert!(
            !check(&outcome, &absence),
            "empty local journal is not proof of absence"
        );
        let mut stream = crate::runner::StreamCapture::default();
        stream.identity_verified = true;
        stream.execution = Some(crate::execution_capture::tests::tool_capture());
        outcome.stream_capture = Some(stream);
        assert!(check(&outcome, &absence));
        let stream = outcome.stream_capture.as_mut().unwrap();
        stream.diagnostics = vec!["agent_live_gap".into(), "capture_truncated".into()];
        assert!(
            check(&outcome, &absence),
            "presentation capture loss must not invalidate the separate canonical Server capture"
        );
        let requested = Criterion::ExecutionToolCount {
            name: "agent".into(),
            min: 1,
            max: 1,
            root_only: true,
            ok: Some(true),
            predicates: vec![JournalJsonPredicate {
                document: JournalToolDocument::Arguments,
                path: "/action".into(),
                equals: Some(serde_json::json!("spawn")),
                contains: None,
            }],
            error_contains: None,
        };
        assert!(check(&outcome, &requested));
        assert!(check(
            &outcome,
            &Criterion::ExecutionToolSequence {
                tools: vec!["agent".into()],
                last_ok: None,
                require_settled: false,
                steps: vec![],
            }
        ));
        assert!(!check(
            &outcome,
            &Criterion::ExecutionChildCount { min: 0, max: 0 }
        ));
        let mut malformed = outcome.clone();
        malformed
            .stream_capture
            .as_mut()
            .unwrap()
            .execution
            .as_mut()
            .unwrap()
            .transcript
            .as_mut()
            .unwrap()
            .items[0]
            .tool_calls[0]
            .arguments = "display preview…".into();
        let mut negative_predicate = requested.clone();
        if let Criterion::ExecutionToolCount { min, max, .. } = &mut negative_predicate {
            *min = 0;
            *max = 0;
        }
        let unavailable =
            evaluate_execution_fixture(std::slice::from_ref(&negative_predicate), &malformed);
        assert!(!unavailable[0].passed);
        assert!(execution_verification_unavailable(&unavailable[0]));
        assert_eq!(
            crate::classify::classify(&malformed, &unavailable),
            crate::classify::FailureClass::InfraVerificationUnavailable
        );
        let result = Criterion::ExecutionToolCount {
            name: "agent".into(),
            min: 1,
            max: 1,
            root_only: true,
            ok: Some(true),
            predicates: vec![JournalJsonPredicate {
                document: JournalToolDocument::Result,
                path: "/value".into(),
                equals: Some(serde_json::json!(42)),
                contains: None,
            }],
            error_contains: None,
        };
        assert!(check(&outcome, &requested));
        let evaluated = evaluate_execution_fixture(std::slice::from_ref(&requested), &outcome);
        assert!(!execution_verification_unavailable(&evaluated[0]));
        let mut unverified = outcome.clone();
        unverified
            .stream_capture
            .as_mut()
            .unwrap()
            .identity_verified = false;
        let unavailable = evaluate_execution_fixture(std::slice::from_ref(&requested), &unverified);
        assert!(!unavailable[0].passed);
        assert!(execution_verification_unavailable(&unavailable[0]));
        assert!(check(&outcome, &result));
        let mut mixed = outcome.clone();
        let capture = mixed
            .stream_capture
            .as_mut()
            .unwrap()
            .execution
            .as_mut()
            .unwrap();
        capture.run_tree.runs[0].total_tool_calls = 2;
        let items = &mut capture.transcript.as_mut().unwrap().items;
        let mut rejected_request = items[0].clone();
        rejected_request.item_seq = 4;
        rejected_request.source_event_id = Some("rejected-request".into());
        rejected_request.tool_calls[0].tool_use_id = "rejected-call".into();
        let mut rejected_result = items[1].clone();
        rejected_result.item_seq = 5;
        rejected_result.source_event_id = Some("rejected-result".into());
        rejected_result.content = "Rejected arguments, not a JSON result.".into();
        rejected_result.tool_result.as_mut().unwrap().tool_use_id = "rejected-call".into();
        items.extend([rejected_request, rejected_result]);
        for (status, available) in [("rejected", true), ("completed", false), ("reused", false)] {
            mixed
                .stream_capture
                .as_mut()
                .unwrap()
                .execution
                .as_mut()
                .unwrap()
                .transcript
                .as_mut()
                .unwrap()
                .items[4]
                .tool_result
                .as_mut()
                .unwrap()
                .status = Some(status.into());
            let evaluated = evaluate_execution_fixture(std::slice::from_ref(&result), &mixed);
            assert_eq!(evaluated[0].passed, available, "{status}");
            if !available {
                assert!(execution_verification_unavailable(&evaluated[0]));
            }
        }
        malformed = outcome.clone();
        malformed
            .stream_capture
            .as_mut()
            .unwrap()
            .execution
            .as_mut()
            .unwrap()
            .transcript
            .as_mut()
            .unwrap()
            .items[1]
            .content = "{\"value\":42}\ndisplay advisory".into();
        let unavailable = evaluate_execution_fixture(std::slice::from_ref(&result), &malformed);
        assert!(!unavailable[0].passed && execution_verification_unavailable(&unavailable[0]));
        outcome
            .stream_capture
            .as_mut()
            .unwrap()
            .execution
            .as_mut()
            .unwrap()
            .transcript = None;
        assert!(!check(&outcome, &absence));
        for composite in [
            Criterion::AllOf {
                criteria: vec![absence.clone()],
            },
            Criterion::AnyOf {
                criteria: vec![absence.clone()],
            },
        ] {
            let results = evaluate_execution_fixture(std::slice::from_ref(&composite), &outcome);
            assert!(!results[0].passed);
            assert_eq!(
                crate::classify::classify(&outcome, &results),
                crate::classify::FailureClass::InfraVerificationUnavailable
            );
        }
        outcome.stream_capture.as_mut().unwrap().execution =
            Some(crate::execution_capture::tests::tool_capture());
        let contradiction = Criterion::AllOf {
            criteria: vec![Criterion::ExecutionToolCount {
                name: "agent".into(),
                min: 2,
                max: 2,
                root_only: true,
                ok: None,
                predicates: vec![],
                error_contains: None,
            }],
        };
        let results = evaluate_execution_fixture(std::slice::from_ref(&contradiction), &outcome);
        assert!(!results[0].passed);
        assert_eq!(
            crate::classify::classify(&outcome, &results),
            crate::classify::FailureClass::BehaviorContractViolation
        );
        outcome
            .stream_capture
            .as_mut()
            .unwrap()
            .execution
            .as_mut()
            .unwrap()
            .transcript = None;
        let evaluated = vec![Criterion::ExecutionChildCount { min: 0, max: 0 }, absence];
        for (composite, expected) in [
            (
                Criterion::AllOf {
                    criteria: evaluated.clone(),
                },
                crate::classify::FailureClass::BehaviorContractViolation,
            ),
            (
                Criterion::AnyOf {
                    criteria: evaluated,
                },
                crate::classify::FailureClass::InfraVerificationUnavailable,
            ),
        ] {
            let results = evaluate_execution_fixture(std::slice::from_ref(&composite), &outcome);
            assert!(!results[0].passed);
            assert_eq!(crate::classify::classify(&outcome, &results), expected);
        }
    }

    #[test]
    fn execution_tool_sequence_requires_ordered_subsequence() {
        let mut capture = crate::execution_capture::tests::tool_capture();
        let page = capture.transcript.as_mut().unwrap();
        let request_template = page.items[0].clone();
        let result_template = page.items[1].clone();
        let mut terminal = page.items.pop().unwrap();
        terminal.item_seq = 11;
        terminal.source_event_id = Some("terminal".into());
        page.items.clear();
        for (seq, id, name) in [
            (1_i64, "catalog-before-1", "model_catalog"),
            (3_i64, "catalog-before-2", "model_catalog"),
            (5_i64, "rejected-agent", "agent"),
            (9_i64, "catalog-after", "model_catalog"),
        ] {
            let mut request = request_template.clone();
            request.item_seq = seq;
            request.source_event_id = Some(format!("source-{seq}"));
            request.tool_calls[0].tool_use_id = id.into();
            request.tool_calls[0].name = name.into();
            request.tool_calls[0].arguments = "{}".into();

            let mut result = result_template.clone();
            let result_seq = if seq == 3 { 7 } else { seq + 1 };
            result.item_seq = result_seq;
            result.source_event_id = Some(format!("source-{result_seq}"));
            result.content = "{}".into();
            let receipt = result.tool_result.as_mut().unwrap();
            receipt.tool_use_id = id.into();
            receipt.name = Some(name.into());
            receipt.status = Some(if seq == 9 { "failed" } else { "completed" }.into());
            page.items.extend([request, result]);
        }
        page.items.push(terminal);
        capture.run_tree.runs[0].total_tool_calls = 4;

        let mut outcome = outcome_with_tools(&[]);
        outcome.run_id = Some("root".into());
        let mut stream = crate::runner::StreamCapture::default();
        stream.identity_verified = true;
        stream.execution = Some(capture);
        outcome.stream_capture = Some(stream);
        let criterion = Criterion::ExecutionToolSequence {
            tools: vec![
                "model_catalog".into(),
                "agent".into(),
                "model_catalog".into(),
            ],
            last_ok: Some(true),
            require_settled: true,
            steps: vec![],
        };
        assert!(
            !evaluate_execution_fixture(std::slice::from_ref(&criterion), &outcome)[0].passed,
            "calls before the boundary must not satisfy the sequence"
        );

        {
            let items = &mut outcome
                .stream_capture
                .as_mut()
                .unwrap()
                .execution
                .as_mut()
                .unwrap()
                .transcript
                .as_mut()
                .unwrap()
                .items;
            items[5].tool_result.as_mut().unwrap().status = Some("rejected".into());
            items[2].item_seq = 7;
            items[2].source_event_id = Some("source-7".into());
            items[3].item_seq = 8;
            items[3].source_event_id = Some("source-8".into());
            items[3].tool_result.as_mut().unwrap().status = Some("failed".into());
        }
        assert!(
            !evaluate_execution_fixture(std::slice::from_ref(&criterion), &outcome)[0].passed,
            "a failed recovery call must not satisfy last_ok"
        );
        outcome
            .stream_capture
            .as_mut()
            .unwrap()
            .execution
            .as_mut()
            .unwrap()
            .transcript
            .as_mut()
            .unwrap()
            .items[7]
            .tool_result
            .as_mut()
            .unwrap()
            .status = Some("completed".into());
        assert!(evaluate_execution_fixture(std::slice::from_ref(&criterion), &outcome)[0].passed);
    }

    #[test]
    fn shipped_rejection_cases_require_valid_unexecuted_admission_without_extra_attempts() {
        use astra_turn_core::orchestration::agent_result_wire::render_agent_tool_admission_error_with_kind;
        for (name, model) in [
            ("flash_missing_child_model_fail_closed", "glm-99.99"),
            (
                "flash_rejected_delegation_preserves_parent_tools",
                "glm-99.99",
            ),
        ] {
            let case = crate::case::Case::from_path(
                &std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join(format!("cases/subagent_model_selection/{name}.yaml")),
            )
            .unwrap();
            let criteria: Vec<_> = case
                .criteria
                .into_iter()
                .filter(|criterion| {
                    matches!(
                        criterion,
                        Criterion::ExecutionToolCount { .. }
                            | Criterion::ExecutionToolSequence { .. }
                            | Criterion::ExecutionChildCount { .. }
                            | Criterion::AnyOf { .. }
                    )
                })
                .collect();
            let mut capture = crate::execution_capture::tests::tool_capture();
            capture.run_tree.runs.truncate(1);
            let args = serde_json::json!({"action":"spawn","description":"Read value","prompt":"Reply OK",
                "requested_model_policy":{"mode":"fixed","selector":{"kind":"configured_name","model_name":model}}});
            let mut input = args.clone();
            input.as_object_mut().unwrap().remove("action");
            let input: astra_turn_core::orchestration::spawn_tool::SpawnAgentInput =
                serde_json::from_value(input).unwrap();
            input.validate_execution_request().unwrap();
            let rejection = render_agent_tool_admission_error_with_kind(
                "model selection rejected",
                Some(astra_core::ErrorKind::InvalidRequest),
            );
            let page = capture.transcript.as_mut().unwrap();
            page.items[1].tool_result.as_mut().unwrap().status = Some("rejected".into());
            page.items[0].tool_calls[0].arguments = args.to_string();
            page.items[1].content = rejection.clone();
            let append = |capture: &mut crate::execution_capture::SessionExecutionCapture,
                          name: &str,
                          args: &str,
                          result: &str,
                          status: &str| {
                let page = capture.transcript.as_mut().unwrap();
                let mut request = page.items[0].clone();
                let mut response = page.items[1].clone();
                let seq = page.items.len() as i64 + 1;
                let id = format!("call-{seq}");
                request.item_seq = seq;
                request.source_event_id = Some(format!("source-{seq}"));
                request.tool_calls[0].tool_use_id = id.clone();
                request.tool_calls[0].name = name.into();
                request.tool_calls[0].arguments = args.into();
                response.item_seq = seq + 1;
                response.source_event_id = Some(format!("source-{}", seq + 1));
                response.content = result.into();
                let receipt = response.tool_result.as_mut().unwrap();
                receipt.tool_use_id = id;
                receipt.name = Some(name.into());
                receipt.status = Some(status.into());
                page.items.extend([request, response]);
                capture.run_tree.runs[0].total_tool_calls = (page.items.len() / 2) as u32;
            };
            if name == "flash_rejected_delegation_preserves_parent_tools" {
                let page = capture.transcript.as_mut().unwrap();
                page.items[0].tool_calls[0].name = "model_catalog".into();
                page.items[0].tool_calls[0].arguments = "{}".into();
                page.items[1].content = r#"{"purpose":"chat"}"#.into();
                page.items[1].tool_result.as_mut().unwrap().name = Some("model_catalog".into());
                page.items[1].tool_result.as_mut().unwrap().status = Some("completed".into());
                append(
                    &mut capture,
                    "agent",
                    &args.to_string(),
                    &rejection,
                    "rejected",
                );
                append(
                    &mut capture,
                    "model_catalog",
                    "{}",
                    r#"{"purpose":"chat"}"#,
                    "completed",
                );
            }
            let baseline = capture.clone();
            let mut outcome = outcome_with_tools(&[]);
            outcome.run_id = Some("root".into());
            let mut stream = crate::runner::StreamCapture::default();
            stream.identity_verified = true;
            stream.execution = Some(capture);
            outcome.stream_capture = Some(stream);
            assert!(
                evaluate_execution_fixture(&criteria, &outcome)
                    .iter()
                    .all(|result| result.passed),
                "{name}"
            );
            for fault in [
                "scope-binding",
                "malformed-policy",
                "wrong-selector",
                "substitution",
                "invalid-arguments",
                "authentication",
                "backend",
                "executed",
                "missing-execution-proof",
                "wrong-status",
                "successful-tool",
                "child-started",
                "missing-capture",
            ] {
                let mut changed = baseline.clone();
                let page = changed.transcript.as_mut().unwrap();
                let request = page
                    .items
                    .iter_mut()
                    .flat_map(|item| &mut item.tool_calls)
                    .find(|call| call.name == "agent")
                    .unwrap();
                let mut arguments: serde_json::Value =
                    serde_json::from_str(&request.arguments).unwrap();
                match fault {
                    "malformed-policy" => {
                        arguments["requested_model_policy"] = serde_json::json!({"model":model})
                    }
                    "wrong-selector" => {
                        arguments["requested_model_policy"]["selector"] = serde_json::json!({
                            "kind": "offering_id", "offering_id": model
                        });
                    }
                    "substitution" => {
                        arguments["requested_model_policy"]["selector"]["model_name"] =
                            "another-model".into()
                    }
                    _ => {}
                }
                request.arguments = arguments.to_string();
                let response = page
                    .items
                    .iter_mut()
                    .find(|item| {
                        item.tool_result
                            .as_ref()
                            .is_some_and(|result| result.name.as_deref() == Some("agent"))
                    })
                    .unwrap();
                let mut result: serde_json::Value =
                    serde_json::from_str(&response.content).unwrap();
                match fault {
                    "scope-binding" => {
                        result = serde_json::json!({"status":"failed",
                        "error_kind":"delegation_model_scope_unresolved","advisory":{"executed":false}})
                    }
                    "invalid-arguments" => result["error_kind"] = "tool_invalid_args".into(),
                    "authentication" => result["error_kind"] = "auth".into(),
                    "backend" => result["error_kind"] = "server_error".into(),
                    "executed" => result["executed"] = true.into(),
                    "missing-execution-proof" => {
                        result.as_object_mut().unwrap().remove("executed");
                    }
                    "wrong-status" => result["status"] = "rejected".into(),
                    "successful-tool" => {
                        response.tool_result.as_mut().unwrap().status = Some("completed".into())
                    }
                    _ => {}
                }
                response.content = result.to_string();
                if fault == "child-started" {
                    changed.run_tree.runs.push(
                        crate::execution_capture::tests::tool_capture()
                            .run_tree
                            .runs[1]
                            .clone(),
                    );
                }
                let mut candidate = outcome.clone();
                candidate.stream_capture.as_mut().unwrap().execution = Some(changed);
                if fault == "missing-capture" {
                    candidate.stream_capture = None;
                }
                let evaluated = evaluate_execution_fixture(&criteria, &candidate);
                assert_eq!(
                    evaluated.iter().all(|check| check.passed),
                    fault == "scope-binding",
                    "{name}/{fault}: {evaluated:?}"
                );
            }
            let spawn_arguments = args.to_string();
            for (extra_name, arguments) in [
                ("agent", spawn_arguments.as_str()),
                ("agent", r#"{"action":"get_status"}"#),
                ("model_catalog", "{}"),
            ] {
                if extra_name == "model_catalog"
                    && name != "flash_rejected_delegation_preserves_parent_tools"
                {
                    continue;
                }
                let mut extra = baseline.clone();
                append(
                    &mut extra,
                    extra_name,
                    arguments,
                    if extra_name == "model_catalog" {
                        "Invalid arguments."
                    } else {
                        r#"{"error_kind":"different_failure","status":"failed"}"#
                    },
                    "rejected",
                );
                if extra_name == "model_catalog" {
                    append(
                        &mut extra,
                        "model_catalog",
                        "{}",
                        r#"{"purpose":"chat"}"#,
                        "completed",
                    );
                }
                outcome.stream_capture.as_mut().unwrap().execution = Some(extra);
                let results = evaluate_execution_fixture(&criteria, &outcome);
                if extra_name == "model_catalog" {
                    assert!(
                        results.iter().all(|result| result.passed),
                        "recovered discovery: {results:?}"
                    );
                    continue;
                }
                assert!(
                    results.iter().any(|result| !result.passed),
                    "{name}: {extra_name}"
                );
                assert_eq!(
                    crate::classify::classify(&outcome, &results),
                    crate::classify::FailureClass::BehaviorContractViolation
                );
            }
        }
    }

    #[test]
    fn tool_called_pass_fail() {
        let out = outcome_with_tools(&["spawn_agent", "read_file"]);
        let hit = evaluate_deterministic(
            &[Criterion::ToolCalled {
                name: "spawn_agent".into(),
            }],
            &out,
        );
        assert!(hit[0].passed);
        let miss = evaluate_deterministic(
            &[Criterion::ToolCalled {
                name: "nonexistent".into(),
            }],
            &out,
        );
        assert!(!miss[0].passed);
    }

    #[test]
    fn text_equals_rejects_a_contradictory_answer_that_contains_expected_text() {
        let mut out = outcome_with_tools(&[]);
        out.text = "ECHO_COUNT: 8; actually ECHO_COUNT: 6".into();

        let result = evaluate_deterministic(
            &[Criterion::TextEquals {
                expected: "ECHO_COUNT: 6".into(),
            }],
            &out,
        );

        assert!(!result[0].passed);
    }

    #[test]
    fn text_json_criteria_validate_structure_without_matching_prose() {
        let mut out = outcome_with_tools(&[]);
        out.text = serde_json::json!({
            "context_id": "ctx-1",
            "nodes": [{"id": "prepare"}, {"id": "verify"}],
            "edges": [{"from": "prepare", "to": "verify"}]
        })
        .to_string();

        let results = evaluate_deterministic(
            &[
                Criterion::TextJsonValue {
                    path: "/context_id".into(),
                    equals: serde_json::json!("ctx-1"),
                },
                Criterion::TextJsonArrayCount {
                    path: "/nodes".into(),
                    min: 2,
                    max: 3,
                },
                Criterion::TextJsonPathAbsent {
                    path: "/session_id".into(),
                },
                Criterion::TextJsonDag {
                    nodes_path: "/nodes".into(),
                    node_id_path: "/id".into(),
                    node_required_string_paths: vec![],
                    existing_node_ids: vec![],
                    edges_path: "/edges".into(),
                    predecessor_path: "/from".into(),
                    successor_path: "/to".into(),
                },
            ],
            &out,
        );

        assert!(results.iter().all(|result| result.passed), "{results:#?}");
        assert!(
            results
                .iter()
                .all(|result| result.severity == CriterionSeverity::Hard)
        );
    }

    #[test]
    fn text_json_dag_rejects_cycles_and_undeclared_endpoints() {
        let criterion = Criterion::TextJsonDag {
            nodes_path: "/nodes".into(),
            node_id_path: "/id".into(),
            node_required_string_paths: vec!["/result".into()],
            existing_node_ids: vec![],
            edges_path: "/edges".into(),
            predecessor_path: "/from".into(),
            successor_path: "/to".into(),
        };
        for text in [
            r#"{"nodes":[{"id":"a","result":"A"},{"id":"b","result":"B"}],"edges":[{"from":"a","to":"b"},{"from":"b","to":"a"}]}"#,
            r#"{"nodes":[{"id":"a","result":"A"}],"edges":[{"from":"a","to":"missing"}]}"#,
            r#"{"nodes":[{"id":"a","result":"A"},{"id":"b","result":"B"}],"edges":[{"from":"a","to":"b"},{"from":"a","to":"b"}]}"#,
            r#"{"nodes":[{"id":"a","result":""}],"edges":[]}"#,
        ] {
            let mut out = outcome_with_tools(&[]);
            out.text = text.into();
            let result = evaluate_deterministic(std::slice::from_ref(&criterion), &out);
            assert!(!result[0].passed, "{text}");
        }
    }

    #[test]
    fn text_json_dag_includes_context_nodes_without_allowing_redeclaration_or_cycles() {
        let criterion = Criterion::TextJsonDag {
            nodes_path: "/nodes".into(),
            node_id_path: "/id".into(),
            node_required_string_paths: vec!["/result".into()],
            existing_node_ids: vec!["root".into()],
            edges_path: "/edges".into(),
            predecessor_path: "/from".into(),
            successor_path: "/to".into(),
        };
        validate_criterion(&criterion).unwrap();
        for (document, expected, detail) in [
            (
                serde_json::json!({"nodes":[{"id":"verify","result":"verified"}],
                "edges":[{"from":"verify","to":"root"}]}),
                true,
                "2 nodes",
            ),
            (
                serde_json::json!({"nodes":[{"id":"verify","result":"verified"}],
                "edges":[{"from":"root","to":"verify"},{"from":"verify","to":"root"}]}),
                false,
                "cycle",
            ),
            (
                serde_json::json!({"nodes":[{"id":"root","result":"replacement"}],
                "edges":[]}),
                false,
                "duplicate node",
            ),
            (
                serde_json::json!({"nodes":[{"id":"verify","result":"verified"}],
                "edges":[{"from":"verify","to":"unknown"}]}),
                false,
                "undeclared endpoint",
            ),
        ] {
            let mut outcome = outcome_with_tools(&[]);
            outcome.text = document.to_string();
            let results = evaluate_deterministic(std::slice::from_ref(&criterion), &outcome);
            assert_eq!(results[0].passed, expected, "{results:?}");
            assert!(results[0].detail.contains(detail), "{results:?}");
        }
        for ids in [vec!["root", "root"], vec![" "]] {
            let mut raw = serde_json::to_value(&criterion).unwrap();
            raw["existing_node_ids"] = serde_json::json!(ids);
            let invalid: Criterion = serde_json::from_value(raw).unwrap();
            assert!(validate_criterion(&invalid).is_err());
        }
    }

    #[test]
    fn text_json_contract_rejects_markdown_fences_and_surrounding_prose() {
        let mut out = outcome_with_tools(&[]);
        out.text = "```json\n{\"context_id\":\"ctx-1\"}\n```".into();
        let result = evaluate_deterministic(
            &[Criterion::TextJsonValue {
                path: "/context_id".into(),
                equals: serde_json::json!("ctx-1"),
            }],
            &out,
        );
        assert!(!result[0].passed);
        assert!(result[0].detail.contains("exactly one JSON value"));
    }

    #[test]
    fn text_json_criteria_reject_invalid_pointer_escape_at_load_time() {
        let error = validate_criterion(&Criterion::TextJsonValue {
            path: "/invalid~2escape".into(),
            equals: serde_json::Value::Null,
        })
        .expect_err("invalid RFC 6901 escape must fail before execution");
        assert!(error.contains("only ~0 and ~1"));

        validate_criterion(&Criterion::TextJsonArrayCount {
            path: String::new(),
            min: 1,
            max: 2,
        })
        .expect("the RFC 6901 root pointer must remain available");

        let error = validate_criterion(&Criterion::TextJsonPathAbsent {
            path: String::new(),
        })
        .expect_err("the whole document cannot be absent");
        assert!(error.contains("always present"));
    }

    #[test]
    fn text_not_contains_rejects_stale_topic_contamination() {
        let mut outcome = RunOutcome::new("model");
        outcome.text = "CURSOR-BETA without LEGACY-ALPHA drift".into();
        let results = evaluate_deterministic(
            &[Criterion::TextNotContains {
                needle: "LEGACY-ALPHA".into(),
            }],
            &outcome,
        );
        assert!(!results[0].passed);

        outcome.text = "CURSOR-BETA: cursor mismatch and missing negative test".into();
        let results = evaluate_deterministic(
            &[Criterion::TextNotContains {
                needle: "LEGACY-ALPHA".into(),
            }],
            &outcome,
        );
        assert!(results[0].passed);
    }

    #[test]
    fn any_of_passes_when_one_nested_criterion_passes() {
        let out = outcome_with_tools(&["read_file"]);
        let r = evaluate_deterministic(
            &[Criterion::AnyOf {
                criteria: vec![
                    Criterion::ToolCalled {
                        name: "bash".into(),
                    },
                    Criterion::ToolCalled {
                        name: "read_file".into(),
                    },
                ],
            }],
            &out,
        );

        assert!(r[0].passed);
    }

    #[test]
    fn any_of_short_circuits_after_first_passing_criterion() {
        let out = outcome_with_tools(&["bash"]);
        let r = evaluate_deterministic(
            &[Criterion::AnyOf {
                criteria: vec![
                    Criterion::ToolCalled {
                        name: "bash".into(),
                    },
                    Criterion::TextContains {
                        needle: "sentinel-not-evaluated".into(),
                    },
                ],
            }],
            &out,
        );

        assert!(r[0].passed);
        assert!(
            !r[0].detail.contains("sentinel-not-evaluated"),
            "AnyOf should not evaluate criteria after the first pass"
        );
    }

    #[test]
    fn any_of_fails_when_all_nested_criteria_fail() {
        let out = outcome_with_tools(&["read_file"]);
        let r = evaluate_deterministic(
            &[Criterion::AnyOf {
                criteria: vec![
                    Criterion::ToolCalled {
                        name: "bash".into(),
                    },
                    Criterion::TextContains {
                        needle: "busy-loop".into(),
                    },
                ],
            }],
            &out,
        );

        assert!(!r[0].passed);
    }

    #[test]
    fn all_of_passes_only_when_every_nested_criterion_passes() {
        let mut out = outcome_with_tools(&["bash"]);
        out.turn_rounds = 4;
        out.duration_ms = 20_000;
        out.prompt_tokens = 40_000;
        let r = evaluate_deterministic(
            &[Criterion::AllOf {
                criteria: vec![
                    Criterion::ToolCalled {
                        name: "bash".into(),
                    },
                    Criterion::TurnRoundsBetween { min: 1, max: 6 },
                    Criterion::DurationBetween {
                        min_ms: 1,
                        max_ms: 60_000,
                    },
                    Criterion::TokensBetween {
                        min: 1,
                        max: 100_000,
                    },
                ],
            }],
            &out,
        );

        assert!(r[0].passed);

        out.turn_rounds = 14;
        let r = evaluate_deterministic(
            &[Criterion::AllOf {
                criteria: vec![Criterion::TurnRoundsBetween { min: 1, max: 6 }],
            }],
            &out,
        );
        assert!(!r[0].passed);
        assert_eq!(r[0].severity, CriterionSeverity::Hard);
    }

    #[test]
    fn all_of_short_circuits_after_first_failing_criterion() {
        let out = outcome_with_tools(&["read_file"]);
        let r = evaluate_deterministic(
            &[Criterion::AllOf {
                criteria: vec![
                    Criterion::ToolCalled {
                        name: "bash".into(),
                    },
                    Criterion::TextContains {
                        needle: "sentinel-not-evaluated".into(),
                    },
                ],
            }],
            &out,
        );

        assert!(!r[0].passed);
        assert!(
            !r[0].detail.contains("sentinel-not-evaluated"),
            "AllOf should not evaluate criteria after the first failure"
        );
    }

    #[test]
    fn stderr_matches_uses_regex() {
        let mut out = outcome_with_tools(&[]);
        out.stderr = "some noise\n[diagnostic] {...}\nmore noise".into();
        let r = evaluate_deterministic(
            &[Criterion::StderrMatches {
                pattern: r"^\[diagnostic\]".into(),
            }],
            &out,
        );
        assert!(r[0].passed);
        assert_eq!(r[0].severity, CriterionSeverity::Soft);
    }

    #[test]
    fn stderr_matches_invalid_regex_fails_safely() {
        let out = outcome_with_tools(&[]);
        let r = evaluate_deterministic(
            &[Criterion::StderrMatches {
                pattern: "(".into(),
            }],
            &out,
        );
        assert!(!r[0].passed);
        assert!(r[0].detail.contains("invalid regex"));
    }

    #[test]
    fn tools_count_range_inclusive() {
        let out = outcome_with_tools(&["a", "b", "c"]);
        let inside =
            evaluate_deterministic(&[Criterion::ToolsCountBetween { min: 1, max: 3 }], &out);
        assert!(inside[0].passed);
        let outside =
            evaluate_deterministic(&[Criterion::ToolsCountBetween { min: 5, max: 10 }], &out);
        assert!(!outside[0].passed);
    }

    #[test]
    fn tools_count_uses_inclusive_child_calls_when_terminal_summary_is_absent() {
        let out = RunOutcome {
            tool_calls_count: 0,
            total_tool_calls: 146,
            ..RunOutcome::new("m")
        };
        let result =
            evaluate_deterministic(&[Criterion::ToolsCountBetween { min: 4, max: 18 }], &out);

        assert!(!result[0].passed);
        assert!(result[0].detail.contains("total_tool_calls=146"));
    }

    #[test]
    fn tools_count_does_not_let_partial_step_events_override_terminal_total() {
        let out = RunOutcome {
            tool_calls_count: 20,
            total_tool_calls: 5,
            ..RunOutcome::new("m")
        };
        let result =
            evaluate_deterministic(&[Criterion::ToolsCountBetween { min: 4, max: 18 }], &out);

        assert!(!result[0].passed);
        assert!(result[0].detail.contains("total_tool_calls=20"));
        assert!(result[0].detail.contains("terminal=20, step_events=5"));
    }

    #[test]
    fn final_state_and_interruption_criteria() {
        let out = RunOutcome::new("m")
            .with_final_state("interrupted")
            .with_interruption_kind("budget_exhausted");
        let results = evaluate_deterministic(
            &[
                Criterion::FinalState {
                    expect: "interrupted".into(),
                },
                Criterion::InterruptionKind {
                    expect: "budget_exhausted".into(),
                },
            ],
            &out,
        );
        assert!(results.iter().all(|result| result.passed));
    }

    #[test]
    fn tool_result_class_count_criterion() {
        let mut out = RunOutcome::new("m");
        out.tool_result_class_counts.insert("failed".into(), 2);
        let results = evaluate_deterministic(
            &[Criterion::ToolResultClassCount {
                class: "failed".into(),
                min: 1,
                max: 2,
            }],
            &out,
        );
        assert!(results[0].passed);
        let missing = crate::runner::parse_json_outcome(
            r#"{"text":"Partial result.","tool_calls_count":4,"tool_result_class_counts":{},"final_state":"interrupted"}"#,
            "m",
        );
        let zero_failures = [Criterion::ToolResultClassCount {
            class: "failed".into(),
            min: 0,
            max: 0,
        }];
        assert!(!evaluate_deterministic(&zero_failures, &missing)[0].passed);
        assert!(
            validate_criterion(&Criterion::ToolResultClassCount {
                class: "execution_error".into(),
                min: 0,
                max: 0,
            })
            .is_err()
        );
        assert!(validate_criterion(&zero_failures[0]).is_ok());
        let mut observed_zero = missing;
        observed_zero
            .tool_result_class_counts
            .insert("failed".into(), 0);
        assert!(evaluate_deterministic(&zero_failures, &observed_zero)[0].passed);
    }

    #[test]
    fn judger_variant_not_evaluated_synchronously() {
        let out = outcome_with_tools(&[]);
        let r = evaluate_deterministic(
            &[Criterion::Judger {
                question: "ok?".into(),
                threshold: 0.7,
                model: None,
            }],
            &out,
        );
        // Placeholder-failed; caller runs the async judger separately.
        assert!(!r[0].passed);
        assert!(r[0].detail.contains("judger"));
    }

    #[test]
    fn hard_judger_is_a_required_assertion() {
        let criterion = Criterion::HardJudger {
            question: "did the remote purge succeed?".into(),
            threshold: 0.8,
            model: None,
        };
        assert_eq!(criterion_severity(&criterion), CriterionSeverity::Hard);
        let results = evaluate_deterministic(&[criterion], &outcome_with_tools(&[]));
        assert!(!results[0].passed, "runner must evaluate required judges");
        assert_eq!(results[0].severity, CriterionSeverity::Hard);
    }

    #[test]
    fn criterion_rejects_unknown_fields_instead_of_silently_weakening_a_case() {
        let error = serde_yaml_ng::from_str::<Criterion>(
            "type: judger\nquestion: did it work?\nthreshold: 0.7\nseverity: Hard\n",
        )
        .expect_err("unsupported criterion fields must fail at suite load");
        assert!(error.to_string().contains("severity"), "{error}");
    }

    fn mk_session(events: &[(&str, serde_json::Value)]) -> SessionCapture {
        use crate::session_capture::JournalEvent;
        SessionCapture {
            session_id: "s".into(),
            journal_path: std::path::PathBuf::from("/x"),
            skipped_lines: 0,
            dropped_lines: 0,
            integrity_errors: 0,
            events: events
                .iter()
                .map(|(t, raw)| JournalEvent {
                    event_type: (*t).to_string(),
                    raw: raw.clone(),
                })
                .collect(),
        }
    }

    #[test]
    fn skill_case_requires_successful_argument_bound_invocation() {
        let case: crate::case::Case = serde_yaml_ng::from_str(include_str!(
            "../cases/skill_discovery_uses_skill_tool.yaml"
        ))
        .unwrap();
        let criterion = case
            .criteria
            .iter()
            .find(|criterion| matches!(criterion, Criterion::JournalToolCallCount { .. }))
            .unwrap();
        for ok in [false, true] {
            let session = mk_session(&[(
                "turn",
                serde_json::json!({"tool_calls":[{
                    "tool_call_id":"skill", "name":"skill", "ok":ok,
                    "disposition": if ok { "executed" } else { "rejected" },
                    "args_full":r#"{"skill_name":"analyze-session"}"#
                }]}),
            )]);
            assert_eq!(
                evaluate_deterministic_with_session(
                    std::slice::from_ref(criterion),
                    &outcome_with_tools(&["skill"]),
                    Some(&session)
                )[0]
                .passed,
                ok
            );
        }
    }

    #[test]
    fn root_only_tool_count_excludes_child_calls_and_requires_root_identity() {
        let criterion = Criterion::JournalToolCallCount {
            name: "bash".into(),
            min: 0,
            max: 0,
            root_only: true,
            ok: None,
            document: None,
            path: None,
            equals: None,
        };
        let session = mk_session(&[(
            "turn",
            serde_json::json!({
                "run_id": "child-run",
                "tool_calls": [{"tool_call_id":"child-bash","name":"bash"}]
            }),
        )]);
        let mut outcome = outcome_with_tools(&["agent"]);
        outcome.run_id = Some("root-run".into());
        assert!(
            evaluate_deterministic_with_session(
                std::slice::from_ref(&criterion),
                &outcome,
                Some(&session)
            )[0]
            .passed
        );
        let unknown = mk_session(&[(
            "turn",
            serde_json::json!({
                "tool_calls": [{"tool_call_id":"unknown-bash","name":"bash"}]
            }),
        )]);
        assert!(
            !evaluate_deterministic_with_session(
                std::slice::from_ref(&criterion),
                &outcome,
                Some(&unknown)
            )[0]
            .passed
        );
        outcome.run_id = None;
        assert!(
            !evaluate_deterministic_with_session(&[criterion], &outcome, Some(&session))[0].passed
        );
    }

    #[test]
    fn child_tool_count_requires_distinct_successful_child_runs() {
        let criterion = Criterion::JournalChildToolCallCount {
            parent: "agent_fanout".into(),
            child: "bash".into(),
            min: 2,
            max: 10,
            min_distinct_child_runs: 2,
        };
        let events = [
            (
                "ToolCallStarted",
                "fanout",
                "root",
                vec![],
                "agent_fanout",
                None,
            ),
            ("StepCreated", "child-a", "a", vec!["fanout"], "", None),
            ("StepCreated", "child-b", "b", vec!["fanout"], "", None),
            (
                "ToolCallCompleted",
                "a-bash-1",
                "a",
                vec!["child-a"],
                "bash",
                Some(false),
            ),
            (
                "ToolCallCompleted",
                "a-bash-2",
                "a",
                vec!["child-a"],
                "bash",
                Some(false),
            ),
            (
                "ToolCallCompleted",
                "b-bash",
                "b",
                vec!["child-b"],
                "bash",
                Some(true),
            ),
        ];
        let to_capture = |events: &[_]| {
            let records: Vec<_> = events
                .iter()
                .map(|(kind, id, run, causes, tool, is_error)| {
                    (
                        *kind,
                        serde_json::json!({
                            "event_id": id,
                            "run_id": run,
                            "event_type": kind,
                            "caused_by": causes,
                            "payload": {"tool_name": tool, "is_error": is_error},
                        }),
                    )
                })
                .collect();
            mk_session(&records)
        };
        let denied = to_capture(&events);
        let outcome = outcome_with_tools(&[]);
        let result = evaluate_one(&criterion, &outcome, Some(&denied));
        assert!(
            !result.passed,
            "one productive child cannot cover two slots"
        );
        assert!(result.detail.contains("distinct child runs=1"));

        let mut successful = events;
        successful[5].5 = Some(false);
        let result = evaluate_one(&criterion, &outcome, Some(&to_capture(&successful)));
        assert!(result.passed, "two productive child runs satisfy coverage");
        assert!(validate_criterion(&criterion).is_ok());
        assert!(
            validate_criterion(&Criterion::JournalChildToolCallCount {
                parent: "agent_fanout".into(),
                child: "bash".into(),
                min: 2,
                max: 10,
                min_distinct_child_runs: 11,
            })
            .is_err()
        );
    }

    #[test]
    fn workspace_child_read_requires_successful_causal_completion() {
        let criterion = Criterion::JournalChildToolCallCount {
            parent: "agent_fanout".into(),
            child: "read_file".into(),
            min: 1,
            max: 1,
            min_distinct_child_runs: 1,
        };
        for (is_error, run, linked, expected) in [
            (Some(false), "child", true, true),
            (Some(true), "child", true, false),
            (None, "child", true, false),
            (Some(false), "root", true, false),
            (Some(false), "child", false, false),
        ] {
            let capture = mk_session(&[
                (
                    "ToolCallStarted",
                    serde_json::json!({
                        "event_type": "ToolCallStarted", "event_id": "fanout",
                        "run_id": "root", "payload": {"tool_name": "agent_fanout"},
                    }),
                ),
                (
                    "ToolCallCompleted",
                    serde_json::json!({
                        "event_type": "ToolCallCompleted", "event_id": "read",
                        "run_id": run, "caused_by": if linked { vec!["fanout"] } else { vec![] },
                        "payload": {"tool_name": "read_file", "is_error": is_error},
                    }),
                ),
            ]);
            let results = evaluate_deterministic_with_session(
                std::slice::from_ref(&criterion),
                &outcome_with_tools(&[]),
                Some(&capture),
            );
            assert_eq!(
                results[0].passed, expected,
                "is_error={is_error:?}, run={run}, linked={linked}"
            );
        }
    }

    fn pipeline_feedback_event(
        round: u32,
        cache_identity: &str,
        prompt: u64,
        cache_read: u64,
    ) -> serde_json::Value {
        pipeline_feedback_event_for_run("run-1", round, cache_identity, prompt, cache_read)
    }

    fn provider_prefix_cache_event(
        round: u32,
        fresh: u64,
        cache_read: u64,
        eligible_prefix: u64,
    ) -> serde_json::Value {
        let mut event = pipeline_feedback_event(round, "prefix-a", fresh, cache_read);
        event["metadata"]["runtime_feedback"]["context"]["estimated_cache_eligible_tokens"] =
            serde_json::json!(eligible_prefix);
        event
    }

    fn pipeline_feedback_event_for_run(
        run_id: &str,
        round: u32,
        cache_identity: &str,
        prompt: u64,
        cache_read: u64,
    ) -> serde_json::Value {
        let cache_identity = astra_turn_types::PromptCacheIdentityV1::from_prefixes(
            &[serde_json::json!(cache_identity)],
            &[],
            "provider-prefix-v1",
        )
        .expect("valid cache identity fixture");
        serde_json::json!({
            "type": "pipeline_feedback",
            "turn": 1,
            "metadata": {
                "kind": "Feedback",
                "turn": 1,
                "runtime_feedback": {
                    "schema_version": astra_turn_core::context_feedback::RuntimeFeedbackFrame::SCHEMA_VERSION,
                    "identity": {
                        "session_id": "s",
                        "run_id": run_id,
                        "agent_id": "agent-1",
                        "model_id": "deepseek-v4-flash",
                        "topology": "server_only"
                    },
                    "progress": {
                        "session_turn": 1,
                        "agentic_round_index": round.saturating_sub(1),
                        "llm_rounds_completed": round,
                        "slice_round_limit": 20,
                        "slice_rounds_remaining": 20_u32.saturating_sub(round)
                    },
                    "context": {
                        "prompt_cache_identity": cache_identity,
                        "token_pressure": 0.1,
                        "compaction_tier": "normal"
                    },
                    "request_usage": {
                        "prompt": prompt,
                        "cache_read": cache_read,
                        "cache_creation": 0,
                        "completion": 10
                    },
                    "run_usage": {
                        "prompt": prompt,
                        "cache_read": cache_read,
                        "cache_creation": 0,
                        "completion": 10
                    },
                    "policy_feedback": {"state": "not_evaluated"},
                    "was_truncated": false
                }
            }
        })
    }

    #[test]
    fn session_event_count_passes_when_min_met() {
        let sess = mk_session(&[
            ("llm_round", serde_json::json!({})),
            ("llm_round", serde_json::json!({})),
            ("tool_invocation", serde_json::json!({})),
        ]);
        let out = outcome_with_tools(&[]);
        let r = evaluate_deterministic_with_session(
            &[Criterion::SessionEventCount {
                event_type: "llm_round".into(),
                min: 2,
                max: None,
                json_match: None,
                optional: false,
            }],
            &out,
            Some(&sess),
        );
        assert!(r[0].passed);
        assert_eq!(r[0].severity, CriterionSeverity::Hard);
    }

    #[test]
    fn variable_child_result_requires_unique_slot_and_complete_ordered_handoff() {
        let hash = format!("{:x}", Sha256::digest(b"variable review findings"));
        let children = serde_json::json!([{
            "agent_id": "child-agent", "run_id": "child-run", "status": "completed",
            "result_sha256": hash, "result_truncated": false
        }])
        .to_string();
        let mut session = mk_session(&[
            (
                "agent_spawned",
                serde_json::json!({"metadata": {
                    "run_id": "child-run", "agent_id": "child-agent", "parent_run_id": "parent-run",
                    "fanout_slot": {"slot_index": 0, "group_id": "review-group"}
                }}),
            ),
            (
                "agent_terminated",
                serde_json::json!({"metadata": {
                    "run_id": "child-run", "agent_id": "child-agent", "status": "completed"
                }}),
            ),
            (
                "trace_span",
                serde_json::json!({"metadata": {"attrs": {
                    "parent_run_id": "parent-run", "outcome": "results_staged", "children": children
                }}}),
            ),
            (
                "trace_span",
                serde_json::json!({"metadata": {"attrs": {
                    "parent_run_id": "parent-run", "outcome": "results_adopted", "children": children
                }}}),
            ),
            (
                "trace_span",
                serde_json::json!({"metadata": {"attrs": {
                    "parent_run_id": "parent-run", "outcome": "finalization_accepted"
                }}}),
            ),
        ]);
        let launch = mk_session(&[(
            "llm_round",
            serde_json::json!({
                "turn":1, "round":1, "producer_scope":{"run_id":"parent-run"}, "tool_calls":[{
                    "name":"agent_fanout", "tool_call_id":"launch", "ok":true,
                    "args_full":serde_json::json!({"action":"start", "target_count":1}).to_string(),
                    "result_full":serde_json::json!({"group_id":"review-group", "fanout":{"parent_run_id":"parent-run"},
                        "agents":[{"slot_index":0,"run_id":"child-run","agent_id":"child-agent"}]}).to_string()
                }]
            }),
        )]);
        session.events.extend(launch.events.clone());
        let shipped: crate::case::Case =
            serde_yaml_ng::from_str(include_str!("../cases/parallel_synthesized_review.yaml"))
                .unwrap();
        let criterion = shipped
            .criteria
            .iter()
            .find(|criterion| {
                matches!(criterion,
                    Criterion::SessionChildResultAdopted { spawn_match: Some(predicate), .. }
                        if predicate.equals == serde_json::json!(0)
                )
            })
            .unwrap()
            .clone();
        validate_criterion(&criterion).unwrap();
        let check = |capture: &SessionCapture| {
            evaluate_one(&criterion, &outcome_with_tools(&[]), Some(capture)).passed
        };
        assert!(check(&session));
        for (path, value) in [
            ("/agents/0/run_id", serde_json::json!("wrong-run")),
            ("/agents/0/agent_id", serde_json::json!("wrong-agent")),
            ("/agents/0/slot_index", serde_json::json!(1)),
            ("/fanout/parent_run_id", serde_json::json!("wrong-parent")),
            ("/group_id", serde_json::json!("wrong-group")),
        ] {
            let mut wrong = session.clone();
            let call = &mut wrong.events[5].raw["tool_calls"][0];
            let mut receipt: serde_json::Value =
                serde_json::from_str(call["result_full"].as_str().unwrap()).unwrap();
            *receipt.pointer_mut(path).unwrap() = value;
            call["result_full"] = serde_json::json!(receipt.to_string());
            assert!(!check(&wrong), "launch receipt mismatch {path}");
        }
        let mut duplicate = session.clone();
        let call = &mut duplicate.events[5].raw["tool_calls"][0];
        let mut receipt: serde_json::Value =
            serde_json::from_str(call["result_full"].as_str().unwrap()).unwrap();
        let row = receipt["agents"][0].clone();
        receipt["agents"].as_array_mut().unwrap().push(row);
        call["result_full"] = serde_json::json!(receipt.to_string());
        assert!(!check(&duplicate), "duplicate launch identity");
        let mut independent = session.clone();
        let mut other = session.events[0].clone();
        other.raw["metadata"]["parent_run_id"] = serde_json::json!("another-parent");
        other.raw["metadata"]["run_id"] = serde_json::json!("independent-child-run");
        other.raw["metadata"]["agent_id"] = serde_json::json!("independent-child-agent");
        other.raw["metadata"]["fanout_slot"]["slot_index"] = serde_json::json!(1);
        independent.events.push(other);
        assert!(
            check(&independent),
            "other parents do not pollute this launch set"
        );
        let mut wrong = session.clone();
        wrong.events.remove(2);
        assert!(!check(&wrong), "adoption alone is insufficient");
        let mut wrong = session.clone();
        wrong.events.push(wrong.events[0].clone());
        assert!(!check(&wrong), "duplicate slot identity is ambiguous");
        for index in [2, 3] {
            for (field, value) in [
                ("result_sha256", serde_json::json!("wrong")),
                ("result_truncated", serde_json::json!(true)),
                ("run_id", serde_json::json!("other-child")),
                ("agent_id", serde_json::json!("other-agent")),
            ] {
                let mut wrong = session.clone();
                let mut children: serde_json::Value = serde_json::from_str(
                    wrong.events[index].raw["metadata"]["attrs"]["children"]
                        .as_str()
                        .unwrap(),
                )
                .unwrap();
                children[0][field] = value;
                wrong.events[index].raw["metadata"]["attrs"]["children"] =
                    serde_json::json!(children.to_string());
                assert!(!check(&wrong), "{index} {field}");
            }
            let mut wrong = session.clone();
            wrong.events[index].raw["metadata"]["attrs"]["parent_run_id"] =
                serde_json::json!("other-parent");
            assert!(!check(&wrong));
        }
        let retrieved: Criterion = serde_yaml_ng::from_str(
            "type: session_child_result_adopted\nallow_get_result: true\nspawn_match:\n  path: /metadata/fanout_slot/slot_index\n  equals: 0\n"
        ).unwrap();
        let mut foreground = mk_session(&[
            ("agent_spawned", session.events[0].raw.clone()),
            ("agent_terminated", session.events[1].raw.clone()),
            (
                "llm_round",
                serde_json::json!({
                    "turn": 1, "round": 2, "producer_scope": {"run_id": "parent-run"}, "tool_calls": [{
                        "name": "agent", "tool_call_id": "read-full-child", "ok": true, "round": 2,
                        "args_full": serde_json::json!({"action":"get_result", "agent_id":"child-agent"}).to_string(),
                        "result_full": serde_json::json!({"result_family":"child_result", "status":"completed", "incomplete":false,
                            "agent_id":"child-agent", "run_id":"child-run", "result":"complete variable findings"}).to_string()
                    }]
                }),
            ),
            (
                "trace_span",
                serde_json::json!({"metadata":{"attrs":{
                    "parent_run_id":"parent-run", "outcome":"finalization_accepted", "round_index":"3"
                }}}),
            ),
        ]);
        let check_retrieved = |capture: &SessionCapture| {
            evaluate_one(&retrieved, &outcome_with_tools(&[]), Some(capture)).passed
        };
        foreground.events.extend(launch.events.clone());
        assert!(check_retrieved(&foreground));
        let mut aggregate = foreground.clone();
        aggregate.events[0].raw["metadata"]["fanout_slot"]["group_id"] =
            serde_json::json!("review-group");
        let call = &mut aggregate.events[2].raw["tool_calls"][0];
        let body: serde_json::Value =
            serde_json::from_str(call["result_full"].as_str().unwrap()).unwrap();
        let bytes = body["result"].as_str().unwrap().len();
        let slot = serde_json::json!({"agent_id":"child-agent", "run_id":"child-run", "result":body,
            "result_start_offset":0, "result_end_offset":bytes, "result_bytes":bytes, "result_truncated":false});
        call["name"] = serde_json::json!("agent_fanout");
        call["args_full"] = serde_json::json!(
            serde_json::json!({"action":"get_results", "group_id":"review-group"}).to_string()
        );
        let response = serde_json::json!({"group_id":"review-group", "fanout":{"parent_run_id":"parent-run"}, "results":[slot]});
        call["result_full"] = serde_json::json!(response.to_string());
        assert!(check_retrieved(&aggregate));
        // Real fanout reads mark every slice truncated, including the last
        // page. Complete, consistent coverage is equivalent to one full read.
        let mut paged = aggregate.clone();
        let text = response["results"][0]["result"]["result"].as_str().unwrap();
        for (index, start, end, round) in [(2, 0, 16, 2), (3, 12, bytes, 3)] {
            if index == 3 {
                let page = paged.events[2].clone();
                paged.events.insert(3, page);
            }
            let mut page = response.clone();
            page["results"][0]["result"]["result"] = serde_json::json!(&text[start..end]);
            page["results"][0]["result_start_offset"] = serde_json::json!(start);
            page["results"][0]["result_end_offset"] = serde_json::json!(end);
            page["results"][0]["result_truncated"] = serde_json::json!(true);
            paged.events[index].raw["round"] = serde_json::json!(round);
            paged.events[index].raw["tool_calls"][0]["round"] = serde_json::json!(round);
            paged.events[index].raw["tool_calls"][0]["tool_call_id"] =
                serde_json::json!(format!("page-{index}"));
            paged.events[index].raw["tool_calls"][0]["result_full"] =
                serde_json::json!(page.to_string());
        }
        paged.events[4].raw["metadata"]["attrs"]["round_index"] = serde_json::json!("4");
        assert!(check_retrieved(&paged));
        for index in [2, 3] {
            let mut missing = paged.clone();
            missing.events.remove(index);
            assert!(
                !check_retrieved(&missing),
                "a missing page is not full delivery"
            );
        }
        for (path, value) in [
            ("/results/0/run_id", serde_json::json!("wrong-child")),
            ("/results/0/result_bytes", serde_json::json!(bytes + 1)),
            ("/results/0/result_start_offset", serde_json::json!(17)),
            (
                "/results/0/result/result",
                serde_json::json!(text[12..].replacen('a', "X", 1)),
            ),
            ("/results/0/result/status", serde_json::json!("failed")),
        ] {
            let mut wrong = paged.clone();
            let mut page: serde_json::Value = serde_json::from_str(
                wrong.events[3].raw["tool_calls"][0]["result_full"]
                    .as_str()
                    .unwrap(),
            )
            .unwrap();
            *page.pointer_mut(path).unwrap() = value;
            if path == "/results/0/result_start_offset" {
                page["results"][0]["result"]["result"] = serde_json::json!(&text[17..]);
            }
            wrong.events[3].raw["tool_calls"][0]["result_full"] =
                serde_json::json!(page.to_string());
            assert!(!check_retrieved(&wrong), "invalid paged result {path}");
        }
        let mut premature = paged.clone();
        premature.events[4].raw["metadata"]["attrs"]["round_index"] = serde_json::json!("3");
        assert!(
            !check_retrieved(&premature),
            "all pages must precede finalization"
        );
        for (field, value) in [
            ("result_truncated", serde_json::json!(true)),
            ("result_start_offset", serde_json::json!(1)),
            ("result_end_offset", serde_json::json!(bytes - 1)),
            ("run_id", serde_json::json!("other-child")),
        ] {
            let mut wrong = aggregate.clone();
            let mut response = response.clone();
            response["results"][0][field] = value;
            wrong.events[2].raw["tool_calls"][0]["result_full"] =
                serde_json::json!(response.to_string());
            assert!(!check_retrieved(&wrong), "partial or wrong slot {field}");
        }

        foreground.events[3].raw["metadata"]["attrs"]["round_index"] = serde_json::json!("2");
        assert!(
            !check_retrieved(&foreground),
            "retrieval must precede parent finalization"
        );
        foreground.events.remove(3);
        assert!(
            !check_retrieved(&foreground),
            "retrieval alone cannot authorize parent completion"
        );
        for pair in [(0, 1), (1, 2), (2, 3), (3, 4)] {
            let mut wrong = session.clone();
            wrong.events.swap(pair.0, pair.1);
            assert!(!check(&wrong), "handoff order {pair:?}");
        }
    }

    #[test]
    fn adopted_child_result_requires_exact_child_parent_hash_and_order() {
        let result = "ASTRA-CHILD-ANSWERED-JSON";
        let hash = format!("{:x}", Sha256::digest(result.as_bytes()));
        let children = serde_json::json!([{
            "agent_id": "child-agent", "run_id": "child-run", "status": "completed",
            "result_sha256": hash, "result_truncated": false
        }])
        .to_string();
        let session = mk_session(&[
            (
                "agent_spawned",
                serde_json::json!({"metadata": {
                    "run_id": "child-run", "agent_id": "child-agent", "parent_run_id": "parent-run",
                    "model_configuration": {"prepared_selection": {"model_name": "glm-5.2"}},
                    "fanout_slot": null
                }}),
            ),
            (
                "agent_terminated",
                serde_json::json!({"metadata": {
                    "run_id": "child-run", "agent_id": "child-agent", "status": "completed"
                }}),
            ),
            (
                "trace_span",
                serde_json::json!({"metadata": {
                    "end_us": 20, "attrs": {"parent_run_id": "parent-run", "outcome": "results_adopted", "children": children}
                }}),
            ),
            (
                "trace_span",
                serde_json::json!({"metadata": {
                    "start_us": 21, "attrs": {"parent_run_id": "parent-run", "outcome": "finalization_accepted"}
                }}),
            ),
        ]);
        let criterion = Criterion::SessionChildResultAdopted {
            expected_result: Some(result.into()),
            spawn_match: None,
            allow_get_result: false,
        };
        let outcome = outcome_with_tools(&[]);
        let check = |capture: &SessionCapture| {
            evaluate_deterministic_with_session(
                std::slice::from_ref(&criterion),
                &outcome,
                Some(capture),
            )[0]
            .passed
        };
        assert!(check(&session));
        assert!(!check(&mk_session(&[])));
        assert!(
            !evaluate_deterministic_with_session(std::slice::from_ref(&criterion), &outcome, None)
                [0]
            .passed
        );
        assert!(!child_result_adoption_proven(
            &session,
            Some("OTHER-RESULT"),
            None,
            false
        ));
        let mismatch = Criterion::SessionChildResultAdopted {
            expected_result: Some("OTHER-RESULT".into()),
            spawn_match: None,
            allow_get_result: false,
        };
        let mut observed = outcome.clone();
        observed.text = result.into();
        let mismatched = evaluate_one(&mismatch, &observed, Some(&session));
        assert!(!mismatched.passed);
        assert!(mismatched.detail.contains("actual child result proven"));
        let unproven = evaluate_one(&mismatch, &observed, Some(&mk_session(&[])));
        assert!(!unproven.passed);
        assert!(!unproven.detail.contains("actual child result proven"));
        let model_match = SessionEventFieldMatch {
            path: "/metadata/model_configuration/prepared_selection/model_name".into(),
            equals: serde_json::json!("required-model"),
        };
        assert!(!child_result_adoption_proven(
            &session,
            Some(result),
            Some(&model_match),
            false
        ));
        let mut model_bound = session.clone();
        model_bound.events[0].raw["metadata"]["model_configuration"] = serde_json::json!({
            "prepared_selection": {"model_name": "required-model"}
        });
        assert!(child_result_adoption_proven(
            &model_bound,
            Some(result),
            Some(&model_match),
            false
        ));
        model_bound.events[0].raw["metadata"]["model_configuration"]["prepared_selection"]["model_name"] =
            serde_json::json!("other-model");
        assert!(!child_result_adoption_proven(
            &model_bound,
            Some(result),
            Some(&model_match),
            false
        ));

        let mut wrong = session.clone();
        wrong.events[1].raw["metadata"]["run_id"] = serde_json::json!("other-child");
        assert!(!check(&wrong));
        let mut wrong = session.clone();
        wrong.events[2].raw["metadata"]["attrs"]["parent_run_id"] =
            serde_json::json!("other-parent");
        assert!(!check(&wrong));
        let mut wrong = session.clone();
        wrong.events[2].raw["metadata"]["attrs"]["children"] = serde_json::json!("[]");
        assert!(!check(&wrong));
        let mut wrong = session.clone();
        let mut truncated: serde_json::Value = serde_json::from_str(
            wrong.events[2].raw["metadata"]["attrs"]["children"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        truncated[0]["result_truncated"] = serde_json::json!(true);
        wrong.events[2].raw["metadata"]["attrs"]["children"] =
            serde_json::json!(truncated.to_string());
        assert!(!check(&wrong));
        let mut clock_shifted = session.clone();
        clock_shifted.events[3].raw["metadata"]["start_us"] = serde_json::json!(19);
        assert!(
            check(&clock_shifted),
            "journal order survives wall-clock changes"
        );
        let mut wrong = session.clone();
        wrong.events.swap(2, 3);
        assert!(!check(&wrong));
        let mut wrong = session.clone();
        wrong.events[3].raw["metadata"]["attrs"]["outcome"] =
            serde_json::json!("finalization_incomplete");
        assert!(!check(&wrong));

        let handoff = &Criterion::SessionChildResultAdopted {
            expected_result: Some(result.into()),
            spawn_match: Some(SessionEventFieldMatch {
                path: "/metadata/model_configuration/prepared_selection/model_name".into(),
                equals: serde_json::json!("glm-5.2"),
            }),
            allow_get_result: true,
        };
        validate_criterion(handoff).expect("valid shipped handoff");
        let handoff_check = |capture: &SessionCapture| {
            evaluate_deterministic_with_session(
                std::slice::from_ref(handoff),
                &outcome,
                Some(capture),
            )[0]
            .passed
        };
        assert!(handoff_check(&session), "canonical adoption remains valid");

        let tool_turn =
            |caller: &str, arguments: serde_json::Value, body: serde_json::Value, ok: bool| {
                let call = astra_services::session_journal::ToolCallRecord {
                    tool_call_id: Some("handoff-call".into()),
                    name: "agent".into(),
                    ok,
                    args_full: Some(arguments.to_string()),
                    result_full: Some(body.to_string()),
                    ..Default::default()
                };
                let event = astra_services::session_journal::JournalEvent::turn(
                    Some("s"),
                    1,
                    None,
                    "fixture",
                    "done",
                    1,
                    0,
                    0,
                    1,
                )
                .with_producer_scope(Some(caller))
                .with_tool_calls(vec![call]);
                mk_session(&[("turn", serde_json::to_value(event).unwrap())])
                    .events
                    .into_iter()
                    .next()
                    .unwrap()
            };
        for caller in ["parent-run", "child-run"] {
            for ok in [true, false] {
                let mut wrong = session.clone();
                let mut children: serde_json::Value = serde_json::from_str(
                    wrong.events[2].raw["metadata"]["attrs"]["children"]
                        .as_str()
                        .unwrap(),
                )
                .unwrap();
                children[0]["result_sha256"] =
                    serde_json::json!(format!("{:x}", Sha256::digest(b"WRONG-RESULT")));
                wrong.events[2].raw["metadata"]["attrs"]["children"] =
                    serde_json::json!(children.to_string());
                wrong.events.push(tool_turn(
                    caller,
                    serde_json::json!({"action": "send_message", "message_type": "text", "message": result}),
                    serde_json::json!({"result_family": "control_receipt", "status": "queued", "success": true}),
                    ok,
                ));
                assert!(
                    !handoff_check(&wrong),
                    "ordinary marker from {caller}, ok={ok}, cannot replace the wrong terminal body"
                );
            }
        }

        let arguments = serde_json::json!({"action": "get_result", "agent_id": "child-agent"});
        // Use the real completed-result renderer, then the run_id enrichment
        // performed by the production get_result owner.
        let mut body: serde_json::Value = serde_json::from_str(
            &astra_turn_core::orchestration::agent_result_wire::render_completed_agent_result(
                "child-agent",
                result,
                None,
            ),
        )
        .unwrap();
        body["run_id"] = serde_json::json!("child-run");
        let foreground =
            |caller: &str, arguments: serde_json::Value, body: serde_json::Value, ok: bool| {
                let mut capture = session.clone();
                capture.events.truncate(2);
                capture.events.push(tool_turn(caller, arguments, body, ok));
                capture
            };
        let healthy = foreground("parent-run", arguments.clone(), body.clone(), true);
        assert!(
            handoff_check(&healthy),
            "healthy foreground retrieval does not need background adoption"
        );
        assert!(!check(&healthy), "adoption-only default remains strict");
        let foreground_mismatch = Criterion::SessionChildResultAdopted {
            expected_result: Some("OTHER-RESULT".into()),
            spawn_match: None,
            allow_get_result: true,
        };
        let retrieved = evaluate_one(&foreground_mismatch, &observed, Some(&healthy));
        assert!(!retrieved.passed);
        assert!(retrieved.detail.contains("actual child result proven"));
        assert!(retrieved.detail.contains("exact parent get_result"));
        assert!(!handoff_check(&foreground(
            "other-parent",
            arguments.clone(),
            body.clone(),
            true
        )));
        assert!(!handoff_check(&foreground(
            "parent-run",
            arguments.clone(),
            body.clone(),
            false
        )));
        let mut wrong_arguments = arguments.clone();
        wrong_arguments["agent_id"] = serde_json::json!("other-agent");
        assert!(!handoff_check(&foreground(
            "parent-run",
            wrong_arguments,
            body.clone(),
            true
        )));
        for (field, value) in [
            ("agent_id", serde_json::json!("other-agent")),
            ("run_id", serde_json::json!("other-run")),
            ("result", serde_json::json!("WRONG-RESULT")),
            ("status", serde_json::json!("still_running")),
            ("incomplete", serde_json::json!(true)),
            ("incomplete", serde_json::json!("false")),
            ("success", serde_json::json!(false)),
            ("error", serde_json::json!("failed")),
            ("result_family", serde_json::json!("control_receipt")),
        ] {
            let mut wrong_body = body.clone();
            wrong_body[field] = value;
            assert!(
                !handoff_check(&foreground(
                    "parent-run",
                    arguments.clone(),
                    wrong_body,
                    true
                )),
                "wrong returned {field} must fail"
            );
        }
        let partial_text = "Review incomplete; final lead unverified.";
        let mut partial_body = body.clone();
        partial_body["result"] = serde_json::json!(partial_text);
        let partial_capture = foreground("parent-run", arguments.clone(), partial_body, true);
        let partial_handoff = Criterion::SessionChildResultAdopted {
            expected_result: Some(partial_text.into()),
            spawn_match: None,
            allow_get_result: true,
        };
        assert!(
            evaluate_deterministic_with_session(
                &[partial_handoff],
                &outcome,
                Some(&partial_capture),
            )[0]
            .passed,
            "result handoff is not proof that the assigned work is complete"
        );

        let mut wrong = healthy.clone();
        wrong.events[1].raw["metadata"]["status"] = serde_json::json!("failed");
        assert!(
            !handoff_check(&wrong),
            "terminal receipt cannot override failed child"
        );
        let mut wrong = healthy;
        wrong.events[0].raw["metadata"]["model_configuration"]["prepared_selection"]["model_name"] =
            serde_json::json!("deepseek-v4-flash");
        assert!(
            !handoff_check(&wrong),
            "wrong model cannot supply the handoff"
        );

        for name in [
            "flash_semantic_model_reference_glm",
            "flash_discover_then_delegate_glm",
        ] {
            let case = crate::case::Case::from_path(
                &std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join(format!("cases/subagent_model_selection/{name}.yaml")),
            )
            .expect("load shipped GLM journey");
            let witness = case
                .criteria
                .iter()
                .find(|criterion| {
                    matches!(criterion, Criterion::ExecutionChildResultsAdopted { .. })
                })
                .expect("GLM journey must prove its actual child result");
            let Criterion::ExecutionChildResultsAdopted { children, .. } = witness else {
                unreachable!()
            };
            let ChildExecutionExpectation {
                expected_result,
                model,
                ..
            } = &children[0];
            let Some(ChildResultExpectation::Text(expected_result)) = expected_result else {
                panic!("literal marker journey must have a text expectation");
            };
            let mut parent_marker = outcome.clone();
            parent_marker.text = expected_result.clone();
            parent_marker.run_id = Some("root".into());
            assert!(
                !evaluate_deterministic(std::slice::from_ref(witness), &parent_marker)[0].passed,
                "parent-only marker must fail"
            );
            let mut capture = crate::execution_capture::tests::capture();
            capture.run_tree.runs[1].runtime.model_name = Some(model.clone());
            let mut stream = crate::runner::StreamCapture::default();
            stream.identity_verified = true;
            stream.execution = Some(capture.clone());
            parent_marker.stream_capture = Some(stream);
            assert!(
                !evaluate_deterministic(std::slice::from_ref(witness), &parent_marker)[0].passed,
                "wrong actual child body must fail"
            );
            capture.reflection.graph_slice.nodes[0]
                .metadata
                .as_mut()
                .unwrap()["execution_spine"]["facts"][1]["children"][0]["result_sha256"] =
                serde_json::json!(format!("{:x}", Sha256::digest(expected_result.as_bytes())));
            capture.transcript.as_mut().unwrap().items[0].content = expected_result.clone();
            parent_marker.stream_capture.as_mut().unwrap().execution = Some(capture);
            assert!(
                evaluate_deterministic(std::slice::from_ref(witness), &parent_marker)[0].passed,
                "exact canonical child adoption remains valid"
            );
        }
    }

    #[test]
    fn shipped_child_question_uses_canonical_custody_and_answer_observation() {
        let case = crate::case::Case::from_path(
            &std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("cases/subagent_model_selection/flash_child_question_parent_answer.yaml"),
        )
        .unwrap();
        assert!(case.criteria.iter().any(|criterion| matches!(criterion,
            Criterion::ExecutionChildResultsAdopted { children, .. }
                if children.len() == 1 && children[0].answered_question
                    && children[0].workspace_mutation == Some(astra_config::user_profile::WorkspaceMutationIntent::ReadOnly))));
        assert!(!case.criteria.iter().any(|criterion| matches!(
            criterion,
            Criterion::AnyOf { .. } | Criterion::SessionChildResultAdopted { .. }
        )));
    }

    #[test]
    fn session_event_json_match_preserves_yaml_null() {
        let parsed: Criterion = serde_yaml_ng::from_str(
            "type: session_event_count\nevent_type: agent_spawned\nmin: 1\njson_match:\n  path: /metadata/model\n  equals: null\n",
        )
        .expect("YAML preserves explicit null in the nested matcher");
        let Criterion::SessionEventCount {
            json_match: Some(predicate),
            ..
        } = &parsed
        else {
            panic!("expected a session event matcher");
        };
        assert!(predicate.equals.is_null());
        validate_criterion(&parsed).expect("parsed null predicate is valid");
        let session = mk_session(&[(
            "agent_spawned",
            serde_json::json!({"metadata": {"model": null}}),
        )]);
        let evaluated = evaluate_deterministic_with_session(
            std::slice::from_ref(&parsed),
            &outcome_with_tools(&[]),
            Some(&session),
        );
        assert!(evaluated[0].passed, "{}", evaluated[0].detail);
    }

    #[test]
    fn session_event_count_can_bind_completed_model_call_to_spawned_child_run() {
        let criterion = Criterion::SessionEventCount {
            event_type: "LlmRoundCompleted".into(),
            min: 1,
            max: None,
            json_match: Some(SessionEventJsonMatch {
                path: "/payload/model".into(),
                equals: serde_json::json!("glm-5.2"),
                unique_by: None,
                same_run_as: Some(SessionEventRunIdMatch {
                    event_type: "agent_spawned".into(),
                    run_id_path: "/metadata/run_id".into(),
                    related_match: None,
                }),
            }),
            optional: false,
        };
        validate_criterion(&criterion).expect("related run identity path is valid");

        let linked = mk_session(&[
            (
                "agent_spawned",
                serde_json::json!({"metadata": {"run_id": "child-run"}}),
            ),
            (
                "LlmRoundCompleted",
                serde_json::json!({
                    "run_id": "child-run",
                    "payload": {"model": "glm-5.2"}
                }),
            ),
            (
                "LlmRoundCompleted",
                serde_json::json!({
                    "run_id": "parent-run",
                    "payload": {"model": "glm-5.2"}
                }),
            ),
            (
                "LlmRoundCompleted",
                serde_json::json!({
                    "run_id": "other-child",
                    "payload": {"model": "other-model"}
                }),
            ),
        ]);
        let result = evaluate_deterministic_with_session(
            std::slice::from_ref(&criterion),
            &outcome_with_tools(&[]),
            Some(&linked),
        );
        assert!(result[0].passed, "{}", result[0].detail);
        assert!(result[0].detail.contains("count=1"));

        let unlinked = mk_session(&[(
            "LlmRoundCompleted",
            serde_json::json!({
                "run_id": "parent-run",
                "payload": {"model": "glm-5.2"}
            }),
        )]);
        let result = evaluate_deterministic_with_session(
            std::slice::from_ref(&criterion),
            &outcome_with_tools(&[]),
            Some(&unlinked),
        );
        assert!(
            !result[0].passed,
            "a parent call must not satisfy child evidence"
        );
    }

    #[test]
    fn session_event_count_binds_lifecycle_metadata_run_without_spoofing_step_run() {
        let criterion = Criterion::SessionEventCount {
            event_type: "agent_terminated".into(),
            min: 1,
            max: Some(1),
            json_match: Some(SessionEventJsonMatch {
                path: "/metadata/status".into(),
                equals: serde_json::json!("completed"),
                unique_by: None,
                same_run_as: Some(SessionEventRunIdMatch {
                    event_type: "agent_spawned".into(),
                    run_id_path: "/metadata/run_id".into(),
                    related_match: None,
                }),
            }),
            optional: false,
        };
        let check = |termination: serde_json::Value| {
            let session = mk_session(&[
                (
                    "agent_spawned",
                    serde_json::json!({"metadata": {"run_id": "child-run"}}),
                ),
                ("agent_terminated", termination),
            ]);
            evaluate_deterministic_with_session(
                std::slice::from_ref(&criterion),
                &outcome_with_tools(&[]),
                Some(&session),
            )[0]
            .passed
        };
        assert!(check(serde_json::json!({"metadata": {
            "run_id": "child-run", "status": "completed"
        }})));
        assert!(!check(serde_json::json!({"metadata": {
            "run_id": "other-run", "status": "completed"
        }})));
        assert!(!check(serde_json::json!({
            "run_id": "other-run",
            "metadata": {"run_id": "child-run", "status": "completed"}
        })));
    }

    #[test]
    fn session_event_count_can_bind_provider_call_to_a_specific_spawn_configuration() {
        let criterion = Criterion::SessionEventCount {
            event_type: "LlmRoundCompleted".into(),
            min: 1,
            max: Some(1),
            json_match: Some(SessionEventJsonMatch {
                path: "/payload/model".into(),
                equals: serde_json::json!("glm-5.2"),
                unique_by: None,
                same_run_as: Some(SessionEventRunIdMatch {
                    event_type: "agent_spawned".into(),
                    run_id_path: "/metadata/run_id".into(),
                    related_match: Some(SessionEventFieldMatch {
                        path: "/metadata/fanout_slot/slot_index".into(),
                        equals: serde_json::json!(1),
                    }),
                }),
            }),
            optional: false,
        };
        validate_criterion(&criterion).expect("specific related event predicate is valid");

        let session = mk_session(&[
            (
                "agent_spawned",
                serde_json::json!({
                    "metadata": {
                        "run_id": "plan-run",
                        "fanout_slot": {"slot_index": 0}
                    }
                }),
            ),
            (
                "agent_spawned",
                serde_json::json!({
                    "metadata": {
                        "run_id": "review-run",
                        "fanout_slot": {"slot_index": 1}
                    }
                }),
            ),
            (
                "LlmRoundCompleted",
                serde_json::json!({
                    "run_id": "review-run",
                    "payload": {"model": "glm-5.2"}
                }),
            ),
        ]);
        let result = evaluate_deterministic_with_session(
            std::slice::from_ref(&criterion),
            &outcome_with_tools(&[]),
            Some(&session),
        );
        assert!(result[0].passed, "{}", result[0].detail);

        let mut wrong_slot = session.clone();
        wrong_slot.events[1].raw["metadata"]["fanout_slot"]["slot_index"] = serde_json::json!(0);
        let result = evaluate_deterministic_with_session(
            std::slice::from_ref(&criterion),
            &outcome_with_tools(&[]),
            Some(&wrong_slot),
        );
        assert!(!result[0].passed, "wrong slot must not satisfy the link");
    }

    #[test]
    fn session_event_count_fails_by_default_when_no_capture() {
        // Pre-fix semantics: this used to skip-pass, which masked
        // genuine session-capture failures. New default: FAIL with
        // an actionable hint. `optional: true` opts back into skip.
        let out = outcome_with_tools(&[]);
        let r = evaluate_deterministic(
            &[Criterion::SessionEventCount {
                event_type: "llm_round".into(),
                min: 2,
                max: None,
                json_match: None,
                optional: false,
            }],
            &out,
        );
        assert!(!r[0].passed, "default must FAIL, not skip");
        assert!(r[0].detail.contains("FAILED"));
        assert!(r[0].detail.contains("optional: true"));
    }

    #[test]
    fn session_event_count_optional_skips_when_no_capture() {
        let out = outcome_with_tools(&[]);
        let r = evaluate_deterministic(
            &[Criterion::SessionEventCount {
                event_type: "llm_round".into(),
                min: 2,
                max: None,
                json_match: None,
                optional: true,
            }],
            &out,
        );
        assert!(r[0].passed, "optional=true must skip-pass");
        assert!(r[0].detail.contains("skipped"));
    }

    #[test]
    fn session_subsystem_health_uses_typed_durable_evidence() {
        let healthy = mk_session(&[
            (
                "turn",
                serde_json::json!({"turn": 4, "text": "Error words in user-visible content are irrelevant"}),
            ),
            (
                "subsystem_diagnostic",
                serde_json::json!({
                    "turn": 3,
                    "metadata": {
                        "severity": "warning",
                        "subsystem": "old_run",
                        "operation": "cleanup",
                        "code": "failed"
                    }
                }),
            ),
        ]);
        let errored = mk_session(&[
            ("turn", serde_json::json!({"turn": 4})),
            (
                "subsystem_diagnostic",
                serde_json::json!({"turn": 4, "metadata": {
                    "severity": "error", "subsystem": "artifact_flush", "operation": "write", "code": "failed"
                }}),
            ),
        ]);
        let degraded = mk_session(&[
            ("turn", serde_json::json!({"turn": 4})),
            (
                "subsystem_diagnostic",
                serde_json::json!({
                    "turn": 4,
                    "metadata": {
                        "severity": "warning",
                        "subsystem": "artifact_flush",
                        "operation": "write",
                        "code": "unavailable"
                    }
                }),
            ),
        ]);
        let outcome = outcome_with_tools(&[]);

        let evaluate = |session: &SessionCapture| {
            evaluate_deterministic_with_session(
                &[Criterion::SessionSubsystemHealthy {
                    settled_subsystem: None,
                }],
                &outcome,
                Some(session),
            )
            .remove(0)
        };
        assert!(evaluate(&healthy).passed);
        assert!(!evaluate(&errored).passed);
        assert!(!evaluate(&degraded).passed);
    }

    #[test]
    fn session_subsystem_health_requires_complete_capture() {
        let outcome = outcome_with_tools(&[]);
        let missing = evaluate_deterministic(
            &[Criterion::SessionSubsystemHealthy {
                settled_subsystem: None,
            }],
            &outcome,
        );
        assert!(!missing[0].passed);

        let mut incomplete = mk_session(&[]);
        incomplete.dropped_lines = 1;
        let result = evaluate_deterministic_with_session(
            &[Criterion::SessionSubsystemHealthy {
                settled_subsystem: None,
            }],
            &outcome,
            Some(&incomplete),
        );
        assert!(!result[0].passed);
        assert!(result[0].detail.contains("incomplete"));
    }

    #[test]
    fn session_criteria_fail_closed_on_malformed_or_truncated_capture() {
        let mut incomplete = mk_session(&[(
            "tool_invocation",
            serde_json::json!({"metadata": {"tool_name": "Read"}}),
        )]);
        incomplete.skipped_lines = 1;
        let outcome = outcome_with_tools(&[]);

        let required = evaluate_deterministic_with_session(
            &[Criterion::JournalToolCalled {
                name: "Read".into(),
                optional: false,
            }],
            &outcome,
            Some(&incomplete),
        );
        assert!(!required[0].passed);
        assert!(required[0].detail.contains("evidence incomplete"));

        let optional = evaluate_deterministic_with_session(
            &[Criterion::JournalToolCalled {
                name: "Read".into(),
                optional: true,
            }],
            &outcome,
            Some(&incomplete),
        );
        assert!(optional[0].passed);
        assert!(optional[0].detail.contains("optional criterion skipped"));
    }

    #[test]
    fn journal_tool_called_reads_from_session_not_envelope() {
        // RunOutcome.tools_used is empty but journal shows Read was
        // invoked — journal is the source of truth (subagent calls
        // may not flow back through the envelope).
        let sess = mk_session(&[(
            "turn",
            serde_json::json!({
                "type": "turn",
                "ts": "2026-08-09T00:00:01Z",
                "session_id": "s",
                "turn": 1,
                "tool_calls": [{"name": "Read", "ok": true, "ms": 1}]
            }),
        )]);
        let out = outcome_with_tools(&[]);
        let r = evaluate_deterministic_with_session(
            &[Criterion::JournalToolCalled {
                name: "Read".into(),
                optional: false,
            }],
            &out,
            Some(&sess),
        );
        assert!(r[0].passed);
    }

    #[test]
    fn journal_tool_called_fails_when_tool_missing() {
        let sess = mk_session(&[(
            "turn",
            serde_json::json!({
                "type": "turn",
                "ts": "2026-08-09T00:00:01Z",
                "session_id": "s",
                "turn": 1,
                "tool_calls": [{"name": "Read", "ok": true, "ms": 1}]
            }),
        )]);
        let out = outcome_with_tools(&[]);
        let r = evaluate_deterministic_with_session(
            &[Criterion::JournalToolCalled {
                name: "Grep".into(),
                optional: false,
            }],
            &out,
            Some(&sess),
        );
        assert!(!r[0].passed);
        assert!(r[0].detail.contains("NOT invoked"));
    }

    #[test]
    fn journal_tool_called_fails_by_default_when_no_capture() {
        let out = outcome_with_tools(&[]);
        let r = evaluate_deterministic(
            &[Criterion::JournalToolCalled {
                name: "Read".into(),
                optional: false,
            }],
            &out,
        );
        assert!(!r[0].passed, "default must FAIL");
        assert!(r[0].detail.contains("FAILED"));
        assert_eq!(r[0].severity, CriterionSeverity::Hard);
    }

    #[test]
    fn journal_tool_called_optional_skips_when_no_capture() {
        let out = outcome_with_tools(&[]);
        let r = evaluate_deterministic(
            &[Criterion::JournalToolCalled {
                name: "Read".into(),
                optional: true,
            }],
            &out,
        );
        assert!(r[0].passed);
        assert!(r[0].detail.contains("skipped"));
        assert_eq!(r[0].severity, CriterionSeverity::Quality);
    }

    #[test]
    fn journal_turn_tool_hidden_checks_only_the_canonical_coordinator_surface() {
        let outcome = outcome_with_tools(&[]);
        let hidden = mk_session(&[
            (
                "turn",
                serde_json::json!({"visible_tools": ["start_work", "tool_search"]}),
            ),
            // A child may legitimately use the attempt-owned tool; this is
            // not evidence that the coordinator surface leaked it.
            (
                "ToolCallCompleted",
                serde_json::json!({"payload": {"tool_name": "settle_work_item"}}),
            ),
        ]);
        let leaked = mk_session(&[(
            "turn",
            serde_json::json!({"visible_tools": ["start_work", "settle_work_item"]}),
        )]);
        let criterion = Criterion::JournalTurnToolHidden {
            name: "settle_work_item".into(),
        };

        let hidden_result = evaluate_deterministic_with_session(
            std::slice::from_ref(&criterion),
            &outcome,
            Some(&hidden),
        );
        assert!(hidden_result[0].passed, "{hidden_result:?}");
        assert_eq!(hidden_result[0].severity, CriterionSeverity::Hard);

        let leaked_result =
            evaluate_deterministic_with_session(&[criterion], &outcome, Some(&leaked));
        assert!(!leaked_result[0].passed, "{leaked_result:?}");
        assert!(leaked_result[0].detail.contains("1/1"));
    }

    #[test]
    fn durable_tool_json_proves_exact_fanout_contract() {
        let sess = mk_session(&[(
            "turn",
            serde_json::json!({
                "tool_calls": [{
                    "tool_call_id": "fanout-call",
                    "name": "agent_fanout",
                    "ok": true,
                    "args_full": r#"{"action":"start","target_count":3}"#,
                    "result_full": r#"{"fanout":{"terminal":3},"provenance":{"all_slots_delivered":true}}"#
                }, {
                    "tool_call_id": "fanout-results-call",
                    "name": "agent_fanout",
                    "ok": true,
                    "args_full": r#"{"action":"get_results","group_id":"review"}"#,
                    "result_full": r#"{"fanout":{"terminal":3},"provenance":{"all_slots_delivered":true}}"#
                }, {
                    "tool_call_id": "schema-rejected-call",
                    "name": "write_file",
                    "ok": false,
                    "args_full": r#"{"path":42}"#,
                    "result_full": r#"{"error_kind":"tool_invalid_args"}"#,
                    "error_kind": "tool_invalid_args",
                    "disposition": "rejected",
                    "pre_dispatch_rejection": "provider_schema_validation"
                }]
            }),
        )]);
        let criteria = [
            Criterion::JournalToolCallCount {
                ok: None,
                name: "agent_fanout".into(),
                min: 1,
                max: 1,
                root_only: false,
                document: Some(JournalToolDocument::Arguments),
                path: Some("/action".into()),
                equals: Some(serde_json::json!("start")),
            },
            Criterion::JournalToolJson {
                name: "agent_fanout".into(),
                document: JournalToolDocument::Arguments,
                path: "/target_count".into(),
                equals: serde_json::json!(3),
                where_match: None,
                allow_missing: false,
            },
            Criterion::JournalToolJson {
                name: "agent_fanout".into(),
                document: JournalToolDocument::Result,
                path: "/provenance/all_slots_delivered".into(),
                equals: serde_json::json!(true),
                where_match: None,
                allow_missing: false,
            },
            Criterion::JournalToolJson {
                name: "write_file".into(),
                document: JournalToolDocument::RuntimeMetadata,
                path: "/pre_dispatch_rejection".into(),
                equals: serde_json::json!("provider_schema_validation"),
                where_match: None,
                allow_missing: false,
            },
        ];
        let results =
            evaluate_deterministic_with_session(&criteria, &outcome_with_tools(&[]), Some(&sess));
        assert!(results.iter().all(|result| result.passed), "{results:?}");
        assert!(
            results
                .iter()
                .all(|result| result.severity == CriterionSeverity::Hard)
        );

        let wrong = evaluate_deterministic_with_session(
            &[Criterion::JournalToolJson {
                name: "agent_fanout".into(),
                document: JournalToolDocument::Result,
                path: "/fanout/terminal".into(),
                equals: serde_json::json!(2),
                where_match: None,
                allow_missing: false,
            }],
            &outcome_with_tools(&[]),
            Some(&sess),
        );
        assert!(!wrong[0].passed, "partial settlement must fail");

        let wrong_stage = evaluate_deterministic_with_session(
            &[Criterion::JournalToolJson {
                name: "write_file".into(),
                document: JournalToolDocument::RuntimeMetadata,
                path: "/pre_dispatch_rejection".into(),
                equals: serde_json::json!("handler_error"),
                where_match: None,
                allow_missing: false,
            }],
            &outcome_with_tools(&[]),
            Some(&sess),
        );
        assert!(
            !wrong_stage[0].passed,
            "another rejection stage must not match"
        );

        let case: crate::case::Case =
            serde_yaml_ng::from_str(include_str!("../cases/fanout_completion_truth.yaml")).unwrap();
        let no_extra_spawn = case.criteria.iter().find(|criterion| {
            matches!(criterion, Criterion::JournalToolCallCount { name, .. } if name == "agent")
        }).unwrap();
        for (action, allowed) in [("wait", true), ("spawn", false)] {
            let session = mk_session(&[(
                "turn",
                serde_json::json!({
                    "tool_calls": [{
                        "tool_call_id": "parent-control", "name": "agent", "ok": true,
                        "args_full": serde_json::json!({"action": action}).to_string(),
                        "result_full": "{}"
                    }]
                }),
            )]);
            let result = evaluate_deterministic_with_session(
                std::slice::from_ref(no_extra_spawn),
                &outcome_with_tools(&[]),
                Some(&session),
            );
            assert_eq!(result[0].passed, allowed, "{action}: {result:?}");
        }
    }

    #[test]
    fn durable_tool_json_can_assert_optional_field_is_unset() {
        let session_with_args = |args: &str| {
            mk_session(&[(
                "turn",
                serde_json::json!({
                    "tool_calls": [{
                        "tool_call_id": "spawn-call",
                        "name": "agent",
                        "ok": true,
                        "args_full": args,
                        "result_full": "{}"
                    }]
                }),
            )])
        };
        let criterion = Criterion::JournalToolJson {
            name: "agent".into(),
            document: JournalToolDocument::Arguments,
            path: "/requested_model_policy".into(),
            equals: serde_json::Value::Null,
            where_match: Some(JournalJsonPredicate {
                document: JournalToolDocument::Arguments,
                path: "/action".into(),
                equals: Some(serde_json::json!("spawn")),
                contains: None,
            }),
            allow_missing: true,
        };
        let outcome = outcome_with_tools(&[]);

        for args in [
            r#"{"action":"spawn"}"#,
            r#"{"action":"spawn","requested_model_policy":null}"#,
        ] {
            let session = session_with_args(args);
            let result = evaluate_deterministic_with_session(
                std::slice::from_ref(&criterion),
                &outcome,
                Some(&session),
            );
            assert!(result[0].passed, "unset selector should match: {result:?}");
        }

        let selected =
            session_with_args(r#"{"action":"spawn","requested_model_policy":{"mode":"fixed"}}"#);
        let result = evaluate_deterministic_with_session(
            std::slice::from_ref(&criterion),
            &outcome,
            Some(&selected),
        );
        assert!(!result[0].passed, "a non-null selection must not match");

        let selected_then_retrieved = mk_session(&[(
            "turn",
            serde_json::json!({
                "tool_calls": [
                    {"tool_call_id":"spawn-call", "name":"agent", "ok":true,
                     "args_full":r#"{"action":"spawn","requested_model_policy":{"mode":"fixed"}}"#,
                     "result_full":"{}"},
                    {"tool_call_id":"get-call", "name":"agent", "ok":true,
                     "args_full":r#"{"action":"get_result","agent_id":"child"}"#,
                     "result_full":"{}"}
                ]
            }),
        )]);
        let result = evaluate_deterministic_with_session(
            std::slice::from_ref(&criterion),
            &outcome,
            Some(&selected_then_retrieved),
        );
        assert!(
            !result[0].passed,
            "get_result must not supply the spawn's absent selector"
        );

        let null_filter: Criterion = serde_json::from_value(serde_json::json!({
            "type":"journal_tool_json", "name":"agent", "document":"arguments",
            "path":"/requested_model_policy", "equals":null,
            "allow_missing":true,
            "where_match":{"document":"arguments","path":"/action","equals":null}
        }))
        .unwrap();
        assert!(matches!(
            &null_filter,
            Criterion::JournalToolJson { where_match: Some(predicate), .. }
                if predicate.equals.as_ref().is_some_and(serde_json::Value::is_null)
        ));
        let explicit_null = session_with_args(r#"{"action":null,"requested_model_policy":null}"#);
        assert!(
            evaluate_deterministic_with_session(
                std::slice::from_ref(&null_filter),
                &outcome,
                Some(&explicit_null)
            )[0]
            .passed
        );
        let missing_action = session_with_args(r#"{"requested_model_policy":null}"#);
        assert!(
            !evaluate_deterministic_with_session(&[null_filter], &outcome, Some(&missing_action))
                [0]
            .passed
        );

        let strict = Criterion::JournalToolJson {
            name: "agent".into(),
            document: JournalToolDocument::Arguments,
            path: "/requested_model_policy".into(),
            equals: serde_json::Value::Null,
            where_match: None,
            allow_missing: false,
        };
        let missing = session_with_args(r#"{"action":"spawn"}"#);
        let result = evaluate_deterministic_with_session(&[strict], &outcome, Some(&missing));
        assert!(
            !result[0].passed,
            "exact null assertion must continue distinguishing a missing key"
        );

        for unusable in ["not-json", "[]", "null"] {
            let session = session_with_args(unusable);
            let result = evaluate_deterministic_with_session(
                std::slice::from_ref(&criterion),
                &outcome,
                Some(&session),
            );
            assert!(
                !result[0].passed,
                "unusable/non-object arguments must not count as an omitted property: {unusable}"
            );
        }

        let missing_document = mk_session(&[(
            "turn",
            serde_json::json!({
                "tool_calls": [{
                    "tool_call_id": "spawn-call",
                    "name": "agent",
                    "ok": true,
                    "result_full": "{}"
                }]
            }),
        )]);
        let result = evaluate_deterministic_with_session(
            std::slice::from_ref(&criterion),
            &outcome,
            Some(&missing_document),
        );
        assert!(
            !result[0].passed,
            "missing arguments evidence must not count as an omitted property"
        );
    }

    #[test]
    fn durable_tool_json_contains_can_assert_failed_invocation_error() {
        let sess = mk_session(&[(
            "turn",
            serde_json::json!({
                "tool_calls": [{
                    "tool_call_id": "failed-probe",
                    "name": "bash",
                    "ok": false,
                    "args_full": r#"{"command":"probe"}"#,
                    "error": "status=failed\n[exit code: 1]"
                }]
            }),
        )]);
        let criterion = Criterion::JournalToolJsonContains {
            name: "bash".into(),
            document: JournalToolDocument::Error,
            path: String::new(),
            contains: "[exit code: 1]".into(),
            ok: None,
        };

        let results = evaluate_deterministic_with_session(
            &[criterion],
            &outcome_with_tools(&[]),
            Some(&sess),
        );
        assert!(
            results[0].passed,
            "failed invocation error must remain inspectable: {results:?}"
        );
    }

    #[test]
    fn durable_error_criterion_fails_closed_on_conflicting_replay() {
        let sess = mk_session(&[
            (
                "turn",
                serde_json::json!({
                    "run_id": "run-1",
                    "tool_calls": [{
                        "tool_call_id": "probe-1",
                        "name": "bash",
                        "ok": false,
                        "args_full": r#"{"command":"probe"}"#,
                        "error": "exit code 1"
                    }]
                }),
            ),
            (
                "llm_round",
                serde_json::json!({
                    "run_id": "run-1",
                    "tool_calls": [{
                        "tool_call_id": "probe-1",
                        "name": "bash",
                        "ok": false,
                        "args_full": r#"{"command":"probe"}"#,
                        "error": "exit code 127"
                    }]
                }),
            ),
        ]);
        let criterion = Criterion::JournalToolJsonContains {
            name: "bash".into(),
            document: JournalToolDocument::Error,
            path: String::new(),
            contains: "exit code".into(),
            ok: None,
        };

        let results = evaluate_deterministic_with_session(
            &[criterion],
            &outcome_with_tools(&[]),
            Some(&sess),
        );
        assert!(
            !results[0].passed,
            "conflicting replay must not make an error assertion pass: {results:?}"
        );
    }

    #[test]
    fn durable_tool_outcome_count_uses_typed_success_state() {
        let sess = mk_session(&[(
            "turn",
            serde_json::json!({
                "tool_calls": [{
                    "tool_call_id": "failed-start",
                    "name": "start_work",
                    "ok": false,
                    "args_full": r#"{\"activation\":\"start\"}"#,
                    "result_full": r#"{\"error\":\"invalid graph\"}"#
                }, {
                    "tool_call_id": "started",
                    "name": "start_work",
                    "ok": true,
                    "args_full": r#"{\"activation\":\"start\"}"#,
                    "result_full": r#"{\"status\":\"started\"}"#
                }]
            }),
        )]);
        let no_failed_start = Criterion::JournalToolOutcomeCount {
            name: "start_work".into(),
            ok: false,
            min: 0,
            max: 0,
        };
        let one_success = Criterion::JournalToolOutcomeCount {
            name: "start_work".into(),
            ok: true,
            min: 1,
            max: 1,
        };
        let results = evaluate_deterministic_with_session(
            &[no_failed_start, one_success],
            &outcome_with_tools(&[]),
            Some(&sess),
        );
        assert!(!results[0].passed, "the typed failed call must be counted");
        assert!(
            results[1].passed,
            "the typed successful call must be counted"
        );
        assert!(
            results
                .iter()
                .all(|result| result.severity == CriterionSeverity::Hard)
        );
    }

    #[test]
    fn journal_call_diagnostics_partition_candidates_without_exposing_values() {
        let sess = mk_session(&[
            (
                "turn",
                serde_json::json!({"run_id":"root", "tool_calls":[
                    {"tool_call_id":"match","name":"introspect","ok":true,
                     "run_id":"root","args_full":r#"{"facet":"private-expected"}"#},
                    {"tool_call_id":"value","name":"introspect","ok":true,
                     "run_id":"root","args_full":r#"{"facet":"private-actual"}"#},
                    {"tool_call_id":"missing","name":"introspect","ok":true,
                     "run_id":"root","args_full":"{}"},
                    {"tool_call_id":"type","name":"introspect","ok":true,
                     "run_id":"root","args_full":r#"{"facet":7}"#},
                    {"tool_call_id":"failed","name":"introspect","ok":false,
                     "run_id":"root","args_full":"{}"}
                ]}),
            ),
            (
                "turn",
                serde_json::json!({"run_id":"child", "tool_calls":[
                    {"tool_call_id":"child","name":"introspect","ok":true,"args_full":"{}"}
                ]}),
            ),
        ]);
        let criterion = Criterion::JournalToolCallCount {
            name: "introspect".into(),
            min: 2,
            max: 2,
            root_only: true,
            document: Some(JournalToolDocument::Arguments),
            path: Some("/facet".into()),
            equals: Some(serde_json::json!("private-expected")),
            ok: Some(true),
        };
        let mut outcome = outcome_with_tools(&[]);
        outcome.run_id = Some("root".into());
        let results = evaluate_deterministic_with_session(&[criterion], &outcome, Some(&sess));
        assert!(!results[0].passed);
        let raw = results[0].full_detail.as_deref().unwrap();
        let value: serde_json::Value = serde_json::from_str(raw).unwrap();
        assert_eq!(
            value,
            serde_json::json!({
                "kind":"journal_count", "min":2, "max":2, "actual":1,
                "considered":5, "outcome_matches":4, "missing":1,
                "type_mismatch":1, "value_mismatch":1
            })
        );
        assert!(!raw.contains("private-"));
        assert!(!raw.contains("facet"));
        assert!(serde_json::from_str::<JournalDiagnostic>(raw).is_ok());
    }

    #[test]
    fn durable_tool_success_ratio_reports_raw_execution_health() {
        let sess = mk_session(&[(
            "turn",
            serde_json::json!({
                "tool_calls": [
                    {"tool_call_id":"baseline","name":"bash","ok":false},
                    {"tool_call_id":"edit","name":"str_replace","ok":true},
                    {"tool_call_id":"verify","name":"bash","ok":true},
                    {"tool_call_id":"inspect","name":"read_file","ok":true},
                    {"tool_call_id":"pending","name":"read_file"}
                ]
            }),
        )]);
        let results = evaluate_deterministic_with_session(
            &[Criterion::JournalToolSuccessRatio {
                min: 1.0,
                min_calls: 4,
                allowed_failures: 1,
            }],
            &outcome_with_tools(&[]),
            Some(&sess),
        );
        assert!(results[0].passed, "{results:?}");
        assert!(results[0].detail.contains("raw=3/4 (75.0%)"));
        assert!(results[0].detail.contains("adjusted=3/3 (100.0%)"));
        let diagnostic: serde_json::Value =
            serde_json::from_str(results[0].full_detail.as_deref().unwrap()).unwrap();
        assert_eq!(
            diagnostic,
            serde_json::json!({
                "kind":"journal_ratio", "min":1.0, "min_calls":4, "allowed_failures":1,
                "terminal":4, "succeeded":3, "failed":1, "pending":1, "adjusted_terminal":3
            })
        );

        let strict = evaluate_deterministic_with_session(
            &[Criterion::JournalToolSuccessRatio {
                min: 0.76,
                min_calls: 4,
                allowed_failures: 0,
            }],
            &outcome_with_tools(&[]),
            Some(&sess),
        );
        assert!(!strict[0].passed, "{strict:?}");
    }

    #[test]
    fn compaction_handoff_binds_the_saved_receipt_to_an_earlier_history_read() {
        use serde_json::json;

        let mut case = crate::case::Case::from_path(
            &std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("cases/compaction/session_evidence.yaml"),
        )
        .unwrap();
        let mut checks = case.steps.pop().unwrap().criteria;
        checks.retain(|c| matches!(c, Criterion::ExecutionToolSequence { .. }));
        assert_eq!(checks.len(), 1);
        let read = execution_round(
            0,
            "introspect",
            json!({"artifact":"artifact://session/context-history/abc"}),
            "Original evidence\nConfirmed submission 0123456789abcdef01234567 at site x",
        );
        let write = execution_round(
            1,
            "write_file",
            json!({"content":r#"{"receipt": "0123456789abcdef01234567"}"#}),
            "saved",
        );
        let events = [read, write];
        let evaluate = |events: &[(&str, serde_json::Value)]| {
            evaluate_execution_rounds(&checks, events, "").remove(0)
        };
        let accepted = evaluate(&events);
        assert!(accepted.passed, "{accepted:?}");

        for (index, field, value) in [
            (0, "ok", json!(false)),
            (0, "args_full", json!(r#"{"artifact":"artifact://other"}"#)),
            (
                0,
                "result_full",
                json!("Summary references 0123456789abcdef01234567"),
            ),
            (
                1,
                "args_full",
                json!(json!({"content":r#"{"receipt":"0123456789abcdef01234576"}"#}).to_string()),
            ),
        ] {
            let mut changed = events.clone();
            changed[index].1["tool_calls"][0][field] = value;
            assert!(!evaluate(&changed).passed, "{index} {field}");
        }
        let mut same_round = events;
        same_round[1].1["round"] = json!(0);
        same_round[1].1["tool_calls"][0]["round"] = json!(0);
        assert!(!evaluate(&same_round).passed);
    }

    #[test]
    fn compaction_requires_exact_coverage_and_successful_history_recovery() {
        use serde_json::json;
        let case = crate::case::Case::from_path(
            &std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("cases/compaction/session_evidence.yaml"),
        )
        .unwrap();
        let checks = case
            .criteria
            .into_iter()
            .chain(case.steps.into_iter().next_back().unwrap().criteria)
            .filter(|c| {
                matches!(
                    c,
                    Criterion::JournalToolArgumentSet { .. }
                        | Criterion::JournalToolJsonContains { .. }
                        | Criterion::JournalDistinctArtifactReads { .. }
                        | Criterion::JournalToolOutcomeCount { .. }
                )
            })
            .collect::<Vec<_>>();
        let evaluate = |calls: &[serde_json::Value]| {
            let session = mk_session(&[("turn", json!({"tool_calls":calls}))]);
            evaluate_deterministic_with_session(&checks, &outcome_with_tools(&[]), Some(&session))
        };
        let hard_pass = |results: &[CriterionResult]| {
            results
                .iter()
                .all(|r| r.passed || r.severity != CriterionSeverity::Hard)
        };
        let executed = |id: &str, name: &str, args: serde_json::Value| {
            json!({
                "tool_call_id": id, "name": name, "args_full": args,
                "ok": true, "disposition": "executed"
            })
        };
        let mut calls = (1..=12)
            .rev()
            .map(|i| {
                executed(
                    &format!("read-{i}"),
                    "read_file",
                    json!({"path":format!(".continuity/log{i}")}),
                )
            })
            .collect::<Vec<_>>();
        let history = json!({"artifact":"artifact://session/context-history/abc"});
        calls.push(executed("history", "introspect", history.clone()));
        assert!(evaluate(&calls).iter().all(|r| r.passed));
        let mut failed = executed("failed", "introspect", history.clone());
        failed["ok"] = json!(false);
        let mut recovered = calls.clone();
        recovered.insert(12, failed);
        let results = evaluate(&recovered);
        assert!(hard_pass(&results), "{results:?}");
        assert!(results.iter().any(|r| !r.passed
            && r.severity == CriterionSeverity::Soft
            && r.detail.contains("failed calls=1")));
        recovered.pop();
        assert!(!hard_pass(&evaluate(&recovered)));
        for disposition in [
            "suppressed",
            "deferred",
            "unknown",
            "rejected",
            "reused",
            "invalid",
        ] {
            for index in [0, 12] {
                let mut altered = calls.clone();
                altered[index]["disposition"] = json!(disposition);
                assert!(!hard_pass(&evaluate(&altered)), "{index} {disposition}");
            }
        }
        calls.push(executed(
            "again",
            "read_file",
            json!({"path":".continuity/log1"}),
        ));
        calls.push(executed("page", "introspect", history));
        let replayed = evaluate(&calls);
        assert!(hard_pass(&replayed));
        assert!(
            replayed
                .iter()
                .any(|r| !r.passed && r.severity == CriterionSeverity::Soft)
        );
        for (index, field, value) in [
            (0, "args_full", json!({"path":".continuity/log1"})),
            (13, "args_full", json!({"path":".continuity/input"})),
            (13, "args_full", json!({})),
            (13, "ok", json!(false)),
            (13, "disposition", json!(null)),
        ] {
            let mut altered = calls.clone();
            altered[index][field] = value;
            assert!(!hard_pass(&evaluate(&altered)), "{index} {field}");
        }
        // A successful overview cannot certify another call's failed history read.
        calls.last_mut().unwrap()["args_full"] = json!({"facet":"overview"});
        calls[12]["ok"] = json!(false);
        assert!(!hard_pass(&evaluate(&calls)));
    }

    #[test]
    fn artifact_reads_distinguish_paging_and_search_from_replaying_a_page() {
        let check = Criterion::JournalDistinctArtifactReads {
            consumer: "introspect".into(),
        };
        let passes = |args: Vec<serde_json::Value>| {
            let calls: Vec<_> = args
                .into_iter()
                .enumerate()
                .map(|(i, args)| {
                    serde_json::json!({
                        "tool_call_id": format!("read-{i}"), "name":"introspect", "ok":true,"disposition":"executed",
                        "args_full":args.to_string(), "result_full":"bounded page"
                    })
                })
                .collect();
            let session = mk_session(&[("turn", serde_json::json!({"tool_calls":calls}))]);
            evaluate_deterministic_with_session(
                std::slice::from_ref(&check),
                &outcome_with_tools(&[]),
                Some(&session),
            )[0]
            .passed
        };
        assert!(!passes(vec![serde_json::json!({"facet":"overview"})]));
        let mut reads = vec![
            serde_json::json!({"artifact":"a"}),
            serde_json::json!({"artifact":"b"}),
            serde_json::json!({"artifact":"a","offset":100}),
            serde_json::json!({"artifact":"a","find":"value"}),
        ];
        assert!(passes(reads.clone()));
        assert!(!passes(vec![
            reads[0].clone(),
            serde_json::json!("truncated")
        ]));
        reads.push(
            serde_json::json!({"artifact":"a","offset":0,"question":"again","max_bytes":2048}),
        );
        assert!(!passes(reads));
    }

    #[test]
    fn durable_artifact_provenance_requires_exact_prior_handle() {
        let handle = "artifact://session/tool-result/Y2FsbC0x";
        let sess = mk_session(&[(
            "turn",
            serde_json::json!({
                "tool_calls": [{
                    "tool_call_id": "call-1",
                    "name": "bash",
                    "ok": true,
                    "args_full": r#"{"command":"produce evidence"}"#,
                    "result_full": format!("evidence omitted; recover with {handle}")
                }, {
                    "tool_call_id": "call-2",
                    "name": "introspect",
                    "ok": true,
                    "args_full": serde_json::json!({
                        "artifact": handle,
                        "offset": 0,
                        "max_bytes": 256
                    }).to_string(),
                    "result_full": "RECOVERED_EVIDENCE_OK"
                }]
            }),
        )]);
        let criterion = Criterion::JournalArtifactConsumed {
            producer: "bash".into(),
            consumer: "introspect".into(),
        };
        let result = evaluate_deterministic_with_session(
            std::slice::from_ref(&criterion),
            &outcome_with_tools(&[]),
            Some(&sess),
        );
        assert!(result[0].passed, "{}", result[0].detail);

        let reversed = mk_session(&[(
            "turn",
            serde_json::json!({
                "tool_calls": [{
                    "tool_call_id": "call-2",
                    "name": "introspect",
                    "args_full": serde_json::json!({"artifact": handle}).to_string()
                }, {
                    "tool_call_id": "call-1",
                    "name": "bash",
                    "result_full": handle
                }]
            }),
        )]);
        let result = evaluate_deterministic_with_session(
            &[criterion],
            &outcome_with_tools(&[]),
            Some(&reversed),
        );
        assert!(
            !result[0].passed,
            "a future producer cannot justify an earlier consumer"
        );
    }

    #[test]
    fn durable_value_flow_requires_exact_successful_prior_scalar() {
        let call = |id: &str, ok: bool, args: serde_json::Value, result: serde_json::Value| {
            serde_json::json!({
                "tool_call_id": id,
                "name": "memory",
                "ok": ok,
                "args_full": args.to_string(),
                "result_full": result.to_string(),
            })
        };
        let criterion = Criterion::JournalToolValueFlow {
            producer: "memory".into(),
            producer_document: JournalToolDocument::Result,
            producer_path: "/memory_id".into(),
            producer_filter: Some(JournalJsonPredicate {
                document: JournalToolDocument::Arguments,
                path: "/action".into(),
                equals: Some(serde_json::json!("remember")),
                contains: None,
            }),
            consumer: "memory".into(),
            consumer_document: JournalToolDocument::Arguments,
            consumer_paths: vec![
                "/memory_id".into(),
                "/memory_ids".into(),
                "/request/memory_id".into(),
            ],
            consumer_filter: Some(JournalJsonPredicate {
                document: JournalToolDocument::Arguments,
                path: "/action".into(),
                equals: Some(serde_json::json!("forget")),
                contains: None,
            }),
        };
        let mut empty_destination = criterion.clone();
        let Criterion::JournalToolValueFlow { consumer_paths, .. } = &mut empty_destination else {
            unreachable!()
        };
        *consumer_paths = vec![String::new()];
        assert!(
            validate_criterion(&empty_destination).is_err(),
            "consumer destinations must be explicit nonempty pointers"
        );
        let evaluate = |tool_calls: Vec<serde_json::Value>| {
            let session = mk_session(&[("turn", serde_json::json!({"tool_calls": tool_calls}))]);
            evaluate_deterministic_with_session(
                std::slice::from_ref(&criterion),
                &outcome_with_tools(&[]),
                Some(&session),
            )[0]
            .clone()
        };

        let producer = call(
            "produce",
            true,
            serde_json::json!({"action": "remember"}),
            serde_json::json!({"memory_id": "memory-123"}),
        );
        let consumer = call(
            "consume",
            true,
            serde_json::json!({"action": "forget", "memory_ids": ["memory-123"]}),
            serde_json::json!({"purged": 1}),
        );
        assert!(evaluate(vec![producer.clone(), consumer.clone()]).passed);
        assert!(
            evaluate(vec![
                producer.clone(),
                call(
                    "consume-nested",
                    true,
                    serde_json::json!({
                        "action": "forget",
                        "request": {"memory_id": "memory-123"}
                    }),
                    serde_json::json!({"purged": 1}),
                ),
            ])
            .passed,
            "the exact scalar may flow through a nested typed argument subtree"
        );
        assert!(
            !evaluate(vec![consumer.clone(), producer.clone()]).passed,
            "a future producer cannot justify an earlier consumer"
        );
        assert!(
            !evaluate(vec![
                producer.clone(),
                call(
                    "wrong",
                    true,
                    serde_json::json!({"action": "forget", "memory_ids": ["other"]}),
                    serde_json::json!({}),
                ),
            ])
            .passed,
            "a different scalar is not provenance"
        );
        assert!(
            !evaluate(vec![
                producer.clone(),
                call(
                    "mentioned-only",
                    true,
                    serde_json::json!({
                        "action": "forget",
                        "memory_id": "other",
                        "reason": "memory-123"
                    }),
                    serde_json::json!({}),
                ),
            ])
            .passed,
            "an exact value in an unrelated argument is not consumption"
        );
        assert!(
            !evaluate(vec![
                producer.clone(),
                call(
                    "intermediate",
                    true,
                    serde_json::json!({
                        "action": "expand",
                        "memory_id": "memory-123"
                    }),
                    serde_json::json!({}),
                ),
                call(
                    "wrong-forget",
                    true,
                    serde_json::json!({
                        "action": "forget",
                        "memory_id": "other"
                    }),
                    serde_json::json!({}),
                ),
            ])
            .passed,
            "an intermediate consumer and unrelated terminal action cannot be spliced"
        );
        assert!(
            !evaluate(vec![
                call(
                    "failed-producer",
                    false,
                    serde_json::json!({"action": "remember"}),
                    serde_json::json!({"memory_id": "memory-123"}),
                ),
                consumer,
            ])
            .passed,
            "failed producer output cannot certify value flow"
        );

        let mut any_result_item = criterion.clone();
        let Criterion::JournalToolValueFlow {
            consumer_document,
            consumer_paths,
            consumer_filter,
            ..
        } = &mut any_result_item
        else {
            unreachable!()
        };
        *consumer_document = JournalToolDocument::Result;
        *consumer_paths = vec!["/*/memory_id".into()];
        *consumer_filter = None;
        let session = mk_session(&[(
            "turn",
            serde_json::json!({
                "tool_calls": [
                    producer,
                    call(
                        "recall",
                        true,
                        serde_json::json!({"action": "recall"}),
                        serde_json::json!([
                            {"memory_id": "other"},
                            {"memory_id": "memory-123"}
                        ]),
                    )
                ]
            }),
        )]);
        let result = evaluate_deterministic_with_session(
            &[any_result_item],
            &outcome_with_tools(&[]),
            Some(&session),
        );
        assert!(
            result[0].passed,
            "wildcard projection must prove a scalar in any result item"
        );

        let bounded = Criterion::JournalToolValueFlowBound {
            producer_capture: None,
            consumer_capture: None,
            producer: "memory".into(),
            producer_document: JournalToolDocument::Result,
            producer_path: "/memory_id".into(),
            producer_filters: vec![
                JournalJsonPredicate {
                    document: JournalToolDocument::Arguments,
                    path: "/action".into(),
                    equals: Some(serde_json::json!("remember")),
                    contains: None,
                },
                JournalJsonPredicate {
                    document: JournalToolDocument::Arguments,
                    path: "/memory_type".into(),
                    equals: Some(serde_json::json!("working")),
                    contains: None,
                },
            ],
            consumer: "memory".into(),
            consumer_document: JournalToolDocument::Result,
            consumer_paths: vec!["/*/memory_id".into()],
            consumer_filters: vec![
                JournalJsonPredicate {
                    document: JournalToolDocument::Arguments,
                    path: "/action".into(),
                    equals: Some(serde_json::json!("recall")),
                    contains: None,
                },
                JournalJsonPredicate {
                    document: JournalToolDocument::Arguments,
                    path: "/scope".into(),
                    equals: Some(serde_json::json!("session")),
                    contains: None,
                },
            ],
            all_consumers: false,
            min_turns_after_producer: None,
            max_turns_after_producer: None,
        };
        let splice_session = mk_session(&[(
            "turn",
            serde_json::json!({
                "tool_calls": [
                    call(
                        "failed-producer",
                        false,
                        serde_json::json!({"action":"remember", "memory_type":"working"}),
                        serde_json::json!({"memory_id":"memory-123"}),
                    ),
                    call(
                        "session-recall",
                        true,
                        serde_json::json!({"action":"recall", "scope":"session"}),
                        serde_json::json!([]),
                    ),
                    call(
                        "unscoped-recall",
                        true,
                        serde_json::json!({"action":"recall"}),
                        serde_json::json!([{"memory_id":"memory-123"}]),
                    ),
                ]
            }),
        )]);
        let bounded_result = evaluate_deterministic_with_session(
            std::slice::from_ref(&bounded),
            &outcome_with_tools(&[]),
            Some(&splice_session),
        );
        assert!(
            !bounded_result[0].passed,
            "failed producer and unscoped consumer must not be spliced into a bound flow"
        );

        let good_session = mk_session(&[(
            "turn",
            serde_json::json!({
                "tool_calls": [
                    call(
                        "good-producer",
                        true,
                        serde_json::json!({"action":"remember", "memory_type":"working"}),
                        serde_json::json!({"memory_id":"memory-123"}),
                    ),
                    call(
                        "good-consumer",
                        true,
                        serde_json::json!({"action":"recall", "scope":"session"}),
                        serde_json::json!([{"memory_id":"memory-123"}]),
                    ),
                ]
            }),
        )]);
        let bounded_result = evaluate_deterministic_with_session(
            &[bounded],
            &outcome_with_tools(&[]),
            Some(&good_session),
        );
        assert!(
            bounded_result[0].passed,
            "bound filters should accept one valid flow"
        );
    }

    #[test]
    fn bounded_value_flow_can_capture_a_scalar_from_a_prior_text_result() {
        let criterion: Criterion = serde_yaml_ng::from_str(
            r#"
type: journal_tool_value_flow_bound
producer: task_output
producer_document: result
producer_path: ""
producer_capture: 'output_revision ([0-9]+)'
producer_filters:
  - {document: result, path: "", contains: FIRST}
consumer: task_output
consumer_document: arguments
consumer_paths: [/after_output_revision]
consumer_filters:
  - {document: arguments, path: /block, equals: true}
"#,
        )
        .unwrap();
        assert!(validate_criterion(&criterion).is_ok());
        let call = |id: &str, ok: bool, args: serde_json::Value, result: &str| {
            serde_json::json!({
                "name":"task_output", "tool_call_id":id, "ok":ok,
                "args_full":args.to_string(), "result_full":result
            })
        };
        let producer = call(
            "first",
            true,
            serde_json::json!({}),
            "FIRST output_revision 7",
        );
        let consumer = |revision| {
            call(
                "next",
                true,
                serde_json::json!({"block":true,"after_output_revision":revision}),
                "SECOND",
            )
        };
        let evaluate = |calls: Vec<serde_json::Value>| {
            let session = mk_session(&[("turn", serde_json::json!({"tool_calls":calls}))]);
            evaluate_deterministic_with_session(
                std::slice::from_ref(&criterion),
                &outcome_with_tools(&[]),
                Some(&session),
            )[0]
            .passed
        };
        assert!(evaluate(vec![producer.clone(), consumer(7)]));
        assert!(!evaluate(vec![producer.clone(), consumer(8)]));
        assert!(!evaluate(vec![consumer(7), producer.clone()]));
        assert!(!evaluate(vec![
            call(
                "failed",
                false,
                serde_json::json!({}),
                "FIRST output_revision 7"
            ),
            consumer(7)
        ]));
        assert!(!evaluate(vec![
            call("missing", true, serde_json::json!({}), "FIRST"),
            consumer(7)
        ]));
        for pattern in ["no group", "(one)(two)", "("] {
            let mut invalid = criterion.clone();
            let Criterion::JournalToolValueFlowBound {
                producer_capture, ..
            } = &mut invalid
            else {
                unreachable!()
            };
            *producer_capture = Some(pattern.into());
            assert!(validate_criterion(&invalid).is_err());
        }
    }

    #[test]
    fn bounded_value_flow_can_require_a_later_visible_turn() {
        let call = |id: &str, action: &str, result: serde_json::Value| {
            let mut args = serde_json::json!({"action": action});
            if action == "remember" {
                args["memory_type"] = serde_json::json!("working");
            } else if action == "recall" {
                args["scope"] = serde_json::json!("session");
            }
            serde_json::json!({
                "tool_call_id": id,
                "name": "memory",
                "ok": true,
                "args_full": args.to_string(),
                "result_full": result.to_string(),
            })
        };
        let criterion = Criterion::JournalToolValueFlowBound {
            producer_capture: None,
            consumer_capture: None,
            producer: "memory".into(),
            producer_document: JournalToolDocument::Result,
            producer_path: "/memory_id".into(),
            producer_filters: vec![
                JournalJsonPredicate {
                    document: JournalToolDocument::Arguments,
                    path: "/action".into(),
                    equals: Some(serde_json::json!("remember")),
                    contains: None,
                },
                JournalJsonPredicate {
                    document: JournalToolDocument::Arguments,
                    path: "/memory_type".into(),
                    equals: Some(serde_json::json!("working")),
                    contains: None,
                },
            ],
            consumer: "memory".into(),
            consumer_document: JournalToolDocument::Result,
            consumer_paths: vec!["/*/memory_id".into()],
            consumer_filters: vec![
                JournalJsonPredicate {
                    document: JournalToolDocument::Arguments,
                    path: "/action".into(),
                    equals: Some(serde_json::json!("recall")),
                    contains: None,
                },
                JournalJsonPredicate {
                    document: JournalToolDocument::Arguments,
                    path: "/scope".into(),
                    equals: Some(serde_json::json!("session")),
                    contains: None,
                },
            ],
            all_consumers: false,
            min_turns_after_producer: Some(1),
            max_turns_after_producer: None,
        };
        let producer = call(
            "remember-1",
            "remember",
            serde_json::json!({"memory_id": "memory-123"}),
        );
        let consumer = call(
            "recall-1",
            "recall",
            serde_json::json!([{"memory_id": "memory-123"}]),
        );

        let same_turn = mk_session(&[(
            "turn",
            serde_json::json!({"turn": 1, "tool_calls": [producer.clone(), consumer.clone()]}),
        )]);
        let result = evaluate_deterministic_with_session(
            std::slice::from_ref(&criterion),
            &outcome_with_tools(&[]),
            Some(&same_turn),
        );
        assert!(
            !result[0].passed,
            "same-turn evidence must not satisfy a cross-turn gate"
        );

        let cross_turn = mk_session(&[
            (
                "turn",
                serde_json::json!({"turn": 1, "tool_calls": [producer]}),
            ),
            (
                "turn",
                serde_json::json!({"turn": 2, "tool_calls": [consumer]}),
            ),
        ]);
        let result = evaluate_deterministic_with_session(
            std::slice::from_ref(&criterion),
            &outcome_with_tools(&[]),
            Some(&cross_turn),
        );
        assert!(
            result[0].passed,
            "later-turn evidence should satisfy the gate: {result:?}"
        );
    }

    #[test]
    fn run_id_flow_binds_previous_root_to_the_prior_turn_producer() {
        let criterion = Criterion::JournalToolValueFlowBound {
            producer_capture: None,
            consumer_capture: None,
            producer: "agent".into(),
            producer_document: JournalToolDocument::RunId,
            producer_path: "".into(),
            producer_filters: vec![JournalJsonPredicate {
                document: JournalToolDocument::Arguments,
                path: "/action".into(),
                equals: Some(serde_json::json!("spawn")),
                contains: None,
            }],
            consumer: "introspect".into(),
            consumer_document: JournalToolDocument::Result,
            consumer_paths: vec!["/run_id".into()],
            consumer_filters: vec![JournalJsonPredicate {
                document: JournalToolDocument::Arguments,
                path: "/explain/target".into(),
                equals: Some(serde_json::json!("previous")),
                contains: None,
            }],
            all_consumers: false,
            min_turns_after_producer: Some(1),
            max_turns_after_producer: Some(1),
        };
        let spawn = serde_json::json!({
            "tool_call_id": "spawn-1",
            "name": "agent",
            "ok": true,
            "args_full": r#"{"action":"spawn"} "#,
            "result_full": "{}"
        });
        let introspect_previous = serde_json::json!({
            "tool_call_id": "introspect-1",
            "name": "introspect",
            "ok": true,
            "args_full": r#"{"explain":{"target":"previous"}}"#,
            "result_full": r#"{"run_id":"root-1"}"#
        });
        let valid = mk_session(&[
            (
                "turn",
                serde_json::json!({
                    "turn": 1,
                    "run_id": "root-1",
                    "tool_calls": [spawn.clone()]
                }),
            ),
            (
                "turn",
                serde_json::json!({
                    "turn": 2,
                    "run_id": "root-2",
                    "tool_calls": [introspect_previous.clone()]
                }),
            ),
        ]);
        let result = evaluate_deterministic_with_session(
            std::slice::from_ref(&criterion),
            &outcome_with_tools(&[]),
            Some(&valid),
        );
        assert!(result[0].passed, "valid previous-root binding: {result:?}");

        let current_turn_spawn = mk_session(&[
            (
                "turn",
                serde_json::json!({
                    "turn": 1,
                    "run_id": "root-1",
                    "tool_calls": []
                }),
            ),
            (
                "turn",
                serde_json::json!({
                    "turn": 2,
                    "run_id": "root-2",
                    "tool_calls": [spawn, introspect_previous]
                }),
            ),
        ]);
        let result = evaluate_deterministic_with_session(
            &[criterion],
            &outcome_with_tools(&[]),
            Some(&current_turn_spawn),
        );
        assert!(
            !result[0].passed,
            "a current-turn spawn cannot certify an unrelated previous root: {result:?}"
        );
    }

    #[test]
    fn pipeline_avg_cache_hit_ratio_optional_skips_when_no_feedback_turns() {
        let sess = mk_session(&[]);
        let out = outcome_with_tools(&[]);
        let r = evaluate_deterministic_with_session(
            &[Criterion::PipelineAvgCacheHitRatio {
                min: 0.8,
                optional: true,
            }],
            &out,
            Some(&sess),
        );
        assert!(r[0].passed, "optional=true must skip-pass");
        assert!(r[0].detail.contains("skipped"));
    }

    #[test]
    fn pipeline_cache_mean_uses_complete_requests_without_feedback_scalars() {
        let capture = mk_session(&[]);
        let out = cache_request_outcome("r", "t", &[(1, 9, 0), (900, 100, 0), (0, 0, 0)]);
        let criterion = Criterion::PipelineAvgCacheHitRatio {
            min: 0.5,
            optional: false,
        };
        let result = evaluate_deterministic_with_session(
            std::slice::from_ref(&criterion),
            &out,
            Some(&capture),
        );
        assert!(result[0].passed, "{:?}", result[0]);
        assert!(
            result[0]
                .detail
                .contains("primary_request_group_mean_cache_read_share=50.0%")
        );
        let missing = RunOutcome::new("m");
        let result =
            evaluate_with_primary_executions(&[criterion], &out, Some(&capture), &[&out, &missing]);
        assert!(!result[0].passed);
        assert!(result[0].detail.contains("unknown"));
        let zero = cache_request_outcome("r", "t", &[(0, 0, 0)]);
        for optional in [false, true] {
            let result = evaluate_deterministic_with_session(
                &[Criterion::PipelineAvgCacheHitRatio { min: 0.0, optional }],
                &zero,
                Some(&capture),
            );
            assert_eq!(result[0].passed, optional);
            assert!(result[0].detail.contains("n/a (zero input)"));
            assert_eq!(result[0].detail.contains("skipped"), optional);
        }
    }

    #[test]
    fn pipeline_avg_cache_hit_ratio_rejects_invalid_feedback_payload() {
        let capture = mk_session(&[(
            "pipeline_feedback",
            serde_json::json!({
                "metadata": {"cache_hit_ratio": 2.0}
            }),
        )]);
        let criterion = Criterion::PipelineAvgCacheHitRatio {
            min: 0.9,
            optional: false,
        };
        let result = evaluate_deterministic_with_session(
            &[criterion],
            &RunOutcome::new("m"),
            Some(&capture),
        );
        assert!(!result[0].passed);
        assert!(result[0].detail.contains("evidence incomplete"));
    }

    #[test]
    fn optional_pipeline_ratio_skips_invalid_feedback_payload() {
        let capture = mk_session(&[(
            "pipeline_feedback",
            serde_json::json!({
                "metadata": {"cache_hit_ratio": 2.0}
            }),
        )]);
        let criterion = Criterion::PipelineAvgCacheHitRatio {
            min: 0.9,
            optional: true,
        };
        let result = evaluate_deterministic_with_session(
            &[criterion],
            &RunOutcome::new("m"),
            Some(&capture),
        );
        assert!(result[0].passed);
        assert!(result[0].detail.contains("optional criterion skipped"));
    }

    #[test]
    fn pipeline_avg_cache_hit_ratio_fails_when_no_feedback_turns_and_required() {
        let sess = mk_session(&[]);
        let out = outcome_with_tools(&[]);
        let r = evaluate_deterministic_with_session(
            &[Criterion::PipelineAvgCacheHitRatio {
                min: 0.8,
                optional: false,
            }],
            &out,
            Some(&sess),
        );
        assert!(!r[0].passed);
        assert!(r[0].detail.contains("unknown (incomplete input evidence)"));
    }

    #[test]
    fn shipped_cache_matrix_measures_warm_reuse_independently_of_cold_input() {
        let case = crate::case::Case::from_path(
            &std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("cases/cache_provider_matrix_regression.yaml"),
        )
        .unwrap();
        let cold = cache_request_outcome("r1", "t1", &[(10_000, 0, 2_000)]);
        let evaluate = |warm: &RunOutcome| {
            evaluate_with_primary_executions(
                &case.criteria,
                &RunOutcome::new("aggregate"),
                None,
                &[&cold, warm],
            )
            .into_iter()
            .find(|r| matches!(r.criterion, Criterion::ProviderPromptCacheReadRatio { .. }))
            .expect("the warm reuse diagnostic is independent of hard gates")
        };
        for (read, passes) in [(8_000, true), (7_999, false)] {
            let mut warm = cache_request_outcome("r2", "t2", &[(10_000 - read, read, 0)]);
            let result = evaluate(&warm);
            assert_eq!(result.severity, CriterionSeverity::Soft);
            assert_eq!(result.passed, passes, "{result:?}");
            // A provider may report inclusive prompt input and cached reads only.
            for event in &mut warm.explain_capture.as_mut().unwrap().events {
                if event.kind == astra_turn_types::ExplainAnalyzeNodeKindV1::ProviderAttempt
                    && let Some(usage) = &mut event.usage
                {
                    usage.basis = astra_turn_types::ExplainAnalyzeUsageBasisV1::ProviderPartial;
                    usage.measured_input_tokens = Some(10_000);
                    usage.cache_creation_tokens = None;
                    usage.fresh_input_tokens = None;
                }
            }
            let partial = evaluate(&warm);
            assert_eq!(partial.passed, passes, "{partial:?}");
            assert_eq!(partial.detail, result.detail);
        }
    }

    #[test]
    fn stable_prefix_coverage_ignores_total_cache_read_variation_from_history() {
        let sess = mk_session(&[
            (
                "pipeline_feedback",
                provider_prefix_cache_event(1, 500, 27_136, 8_150),
            ),
            (
                "pipeline_feedback",
                provider_prefix_cache_event(2, 25_000, 8_448, 8_150),
            ),
        ]);
        let results = evaluate_deterministic_with_session(
            &[
                Criterion::ProviderStablePrefixCacheCoverage {
                    min: 0.95,
                    min_observations: 2,
                },
                Criterion::ProviderPromptCacheReadNonregressionRatio {
                    min: 0.95,
                    min_pairs: 1,
                    max_identity_transitions_per_run: 0,
                },
            ],
            &outcome_with_tools(&[]),
            Some(&sess),
        );

        assert!(results[0].passed, "{:?}", results[0]);
        assert_eq!(results[0].severity, CriterionSeverity::Quality);
        assert!(results[0].detail.contains("provider-prefix observations=2"));
        assert!(!results[1].passed, "the raw count metric remains available");
        assert!(results[1].detail.contains("worst=31.13%"));
    }

    #[test]
    fn stable_prefix_coverage_requires_multiple_measured_prefix_observations() {
        let sess = mk_session(&[(
            "pipeline_feedback",
            provider_prefix_cache_event(1, 100, 9_000, 9_000),
        )]);
        let result = evaluate_deterministic_with_session(
            &[Criterion::ProviderStablePrefixCacheCoverage {
                min: 0.95,
                min_observations: 2,
            }],
            &outcome_with_tools(&[]),
            Some(&sess),
        );

        assert!(!result[0].passed);
        assert!(result[0].detail.contains("observations=1"));
    }

    #[test]
    fn stable_prefix_observation_gate_requires_data_but_does_not_claim_reuse() {
        let criterion = Criterion::ProviderStablePrefixCacheCoverage {
            min: 0.0,
            min_observations: 1,
        };
        let no_observation = mk_session(&[]);
        let zero_reuse = mk_session(&[(
            "pipeline_feedback",
            provider_prefix_cache_event(1, 9_000, 0, 9_000),
        )]);

        let missing = evaluate_deterministic_with_session(
            std::slice::from_ref(&criterion),
            &outcome_with_tools(&[]),
            Some(&no_observation),
        );
        assert!(!missing[0].passed);
        assert!(missing[0].detail.contains("provider-prefix observations=0"));
        assert!(missing[0].detail.contains("coverage=unknown"));

        let observed = evaluate_deterministic_with_session(
            &[criterion],
            &outcome_with_tools(&[]),
            Some(&zero_reuse),
        );
        assert!(observed[0].passed, "this is an observation-presence gate");
        assert!(observed[0].detail.contains("read=0"));
    }

    #[test]
    fn cache_read_nonregression_uses_only_its_unambiguous_discriminator() {
        let value = serde_json::json!({
            "type": "provider_prompt_cache_read_nonregression_ratio",
            "min": 0.95,
            "min_pairs": 1,
            "max_identity_transitions_per_run": 0
        });
        let criterion: Criterion =
            serde_yaml_ng::from_str(&value.to_string()).expect("new criterion must parse");
        assert!(matches!(
            criterion,
            Criterion::ProviderPromptCacheReadNonregressionRatio { .. }
        ));
        assert_eq!(serde_json::to_value(criterion).unwrap(), value);

        let mut obsolete = value;
        obsolete["type"] = "provider_prompt_cache_stable_prefix_reuse_ratio".into();
        let error = serde_yaml_ng::from_str::<Criterion>(&obsolete.to_string())
            .expect_err("misleading discriminator must not remain an alias");
        assert!(error.to_string().contains("unknown variant"), "{error}");
    }

    #[test]
    fn stable_prefix_coverage_criterion_round_trips() {
        let value = serde_json::json!({
            "type": "provider_stable_prefix_cache_coverage",
            "min": 0.95,
            "min_observations": 2
        });
        let criterion: Criterion = serde_yaml_ng::from_str(&value.to_string())
            .expect("stable-prefix coverage criterion parses");

        assert!(matches!(
            criterion,
            Criterion::ProviderStablePrefixCacheCoverage {
                min_observations: 2,
                ..
            }
        ));
        assert_eq!(serde_json::to_value(criterion).unwrap(), value);
    }

    #[test]
    fn cache_read_nonregression_and_absolute_read_share_are_independent() {
        // Each tuple is (fresh input, cached input) in a primary-only run.
        // With no auxiliary calls, feedback and aggregate round usage agree.
        for (name, usages, expected) in [
            (
                "constant low coverage",
                [(9_000, 1_000), (9_000, 1_000)],
                [true, false],
            ),
            (
                "healthy increasing reads",
                [(100, 9_900), (100, 10_900)],
                [true, true],
            ),
            (
                "high coverage with falling reads",
                [(100, 9_900), (100, 8_900)],
                [false, true],
            ),
        ] {
            let mut events = Vec::new();
            for (index, (fresh, read)) in usages.into_iter().enumerate() {
                let round = index as u32 + 1;
                events.push((
                    "pipeline_feedback",
                    pipeline_feedback_event(round, "prefix-a", fresh, read),
                ));
                events.push((
                    "llm_round",
                    serde_json::json!({
                        "turn": 1,
                        "round": round,
                        "tokens_in": fresh,
                        "cache_read_tokens": read,
                        "cache_creation_tokens": 0
                    }),
                ));
            }
            let result = evaluate_deterministic_with_session(
                &[
                    Criterion::ProviderPromptCacheReadNonregressionRatio {
                        min: 0.95,
                        min_pairs: 1,
                        max_identity_transitions_per_run: 0,
                    },
                    Criterion::ProviderPromptCacheReadRatio {
                        min: 0.95,
                        warmup_turns: 0,
                        warmup_rounds: 0,
                    },
                ],
                &cache_request_outcome("r", "t", &usages.map(|(fresh, read)| (fresh, read, 0))),
                Some(&mk_session(&events)),
            );
            assert_eq!(
                [result[0].passed, result[1].passed],
                expected,
                "{name}: {result:?}"
            );
        }
    }

    #[test]
    fn cache_read_nonregression_scores_each_typed_epoch_after_its_cold_boundary() {
        let sess = mk_session(&[
            (
                "pipeline_feedback",
                pipeline_feedback_event(1, "prefix-a", 30_000, 0),
            ),
            (
                "pipeline_feedback",
                pipeline_feedback_event(2, "prefix-a", 100, 29_900),
            ),
            (
                "pipeline_feedback",
                pipeline_feedback_event(3, "prefix-a", 100, 29_900),
            ),
            (
                "pipeline_feedback",
                pipeline_feedback_event(4, "prefix-b", 30_000, 0),
            ),
            (
                "pipeline_feedback",
                pipeline_feedback_event(5, "prefix-b", 100, 29_900),
            ),
            (
                "pipeline_feedback",
                pipeline_feedback_event(6, "prefix-b", 100, 29_900),
            ),
        ]);
        let criterion = Criterion::ProviderPromptCacheReadNonregressionRatio {
            min: 0.95,
            min_pairs: 2,
            max_identity_transitions_per_run: 1,
        };
        let result = evaluate_deterministic_with_session(
            &[criterion],
            &outcome_with_tools(&[]),
            Some(&sess),
        );

        assert!(result[0].passed, "{:?}", result[0]);
        assert!(result[0].detail.contains("pairs=2"));
        assert!(result[0].detail.contains("max_transitions_per_run=1"));
    }

    #[test]
    fn cache_read_nonregression_compares_reads_independently_of_fresh_input() {
        let sess = mk_session(&[
            (
                "pipeline_feedback",
                pipeline_feedback_event(1, "prefix-a", 30_000, 36_096),
            ),
            (
                "pipeline_feedback",
                pipeline_feedback_event(2, "prefix-a", 3_000, 36_224),
            ),
        ]);
        let criterion = Criterion::ProviderPromptCacheReadNonregressionRatio {
            min: 0.95,
            min_pairs: 1,
            max_identity_transitions_per_run: 0,
        };
        let result = evaluate_deterministic_with_session(
            &[criterion],
            &outcome_with_tools(&[]),
            Some(&sess),
        );
        assert!(result[0].passed, "{}", result[0].detail);
    }

    #[test]
    fn cache_read_nonregression_rejects_repeated_cold_observation_after_recovery() {
        let sess = mk_session(&[
            (
                "pipeline_feedback",
                pipeline_feedback_event(1, "prefix-a", 30_000, 0),
            ),
            (
                "pipeline_feedback",
                pipeline_feedback_event(2, "prefix-a", 30_000, 0),
            ),
            (
                "pipeline_feedback",
                pipeline_feedback_event(3, "prefix-a", 100, 36_000),
            ),
            (
                "pipeline_feedback",
                pipeline_feedback_event(4, "prefix-a", 100, 36_000),
            ),
        ]);
        let criterion = Criterion::ProviderPromptCacheReadNonregressionRatio {
            min: 0.95,
            min_pairs: 1,
            max_identity_transitions_per_run: 0,
        };
        let result = evaluate_deterministic_with_session(
            &[criterion],
            &outcome_with_tools(&[]),
            Some(&sess),
        );

        assert!(!result[0].passed, "{}", result[0].detail);
        assert!(
            result[0].detail.contains("worst=0.00%"),
            "{}",
            result[0].detail
        );
    }

    #[test]
    fn cache_read_nonregression_rejects_read_count_regression() {
        let sess = mk_session(&[
            (
                "pipeline_feedback",
                pipeline_feedback_event(1, "prefix-a", 100, 36_096),
            ),
            (
                "pipeline_feedback",
                pipeline_feedback_event(2, "prefix-a", 100, 32_000),
            ),
        ]);
        let criterion = Criterion::ProviderPromptCacheReadNonregressionRatio {
            min: 0.95,
            min_pairs: 1,
            max_identity_transitions_per_run: 0,
        };
        let result = evaluate_deterministic_with_session(
            &[criterion],
            &outcome_with_tools(&[]),
            Some(&sess),
        );
        assert!(!result[0].passed, "{}", result[0].detail);
    }

    #[test]
    fn cache_read_nonregression_fails_closed_without_identity_or_pair() {
        let mut missing_identity = pipeline_feedback_event(1, "prefix-a", 30_000, 0);
        missing_identity
            .pointer_mut("/metadata/runtime_feedback/context")
            .and_then(serde_json::Value::as_object_mut)
            .expect("context")
            .remove("prompt_cache_identity");
        let missing = mk_session(&[("pipeline_feedback", missing_identity)]);
        let no_pair = mk_session(&[
            (
                "pipeline_feedback",
                pipeline_feedback_event(1, "prefix-a", 30_000, 0),
            ),
            (
                "pipeline_feedback",
                pipeline_feedback_event(2, "prefix-b", 30_000, 0),
            ),
        ]);
        let low_reuse = mk_session(&[
            (
                "pipeline_feedback",
                pipeline_feedback_event(1, "prefix-a", 30_000, 0),
            ),
            (
                "pipeline_feedback",
                pipeline_feedback_event(2, "prefix-a", 10_000, 20_000),
            ),
        ]);
        let criterion = Criterion::ProviderPromptCacheReadNonregressionRatio {
            min: 0.95,
            min_pairs: 1,
            max_identity_transitions_per_run: 10,
        };

        for capture in [&missing, &no_pair, &low_reuse] {
            let result = evaluate_deterministic_with_session(
                std::slice::from_ref(&criterion),
                &outcome_with_tools(&[]),
                Some(capture),
            );
            assert!(!result[0].passed, "{:?}", result[0]);
        }
    }

    #[test]
    fn cache_read_nonregression_rejects_conflicting_mirrors_and_excess_churn() {
        let conflicting = mk_session(&[
            (
                "pipeline_feedback",
                pipeline_feedback_event(1, "prefix-a", 30_000, 0),
            ),
            (
                "pipeline_feedback",
                pipeline_feedback_event(1, "prefix-a", 100, 29_900),
            ),
        ]);
        let churn = mk_session(&[
            (
                "pipeline_feedback",
                pipeline_feedback_event(1, "prefix-a", 30_000, 0),
            ),
            (
                "pipeline_feedback",
                pipeline_feedback_event(2, "prefix-a", 100, 29_900),
            ),
            (
                "pipeline_feedback",
                pipeline_feedback_event(3, "prefix-b", 30_000, 0),
            ),
            (
                "pipeline_feedback",
                pipeline_feedback_event(4, "prefix-b", 100, 29_900),
            ),
            (
                "pipeline_feedback",
                pipeline_feedback_event(5, "prefix-c", 30_000, 0),
            ),
            (
                "pipeline_feedback",
                pipeline_feedback_event(6, "prefix-c", 100, 29_900),
            ),
        ]);
        let criterion = Criterion::ProviderPromptCacheReadNonregressionRatio {
            min: 0.95,
            min_pairs: 1,
            max_identity_transitions_per_run: 1,
        };

        for capture in [&conflicting, &churn] {
            let result = evaluate_deterministic_with_session(
                std::slice::from_ref(&criterion),
                &outcome_with_tools(&[]),
                Some(capture),
            );
            assert!(!result[0].passed, "{:?}", result[0]);
        }
    }

    #[test]
    fn cache_read_nonregression_requires_evidence_from_every_multi_round_run() {
        let sess = mk_session(&[
            (
                "pipeline_feedback",
                pipeline_feedback_event_for_run("root", 1, "root-a", 30_000, 0),
            ),
            (
                "pipeline_feedback",
                pipeline_feedback_event_for_run("root", 2, "root-b", 30_000, 0),
            ),
            (
                "pipeline_feedback",
                pipeline_feedback_event_for_run("root", 3, "root-c", 30_000, 0),
            ),
            (
                "pipeline_feedback",
                pipeline_feedback_event_for_run("child", 1, "child-x", 30_000, 0),
            ),
            (
                "pipeline_feedback",
                pipeline_feedback_event_for_run("child", 2, "child-x", 100, 29_900),
            ),
        ]);
        let criterion = Criterion::ProviderPromptCacheReadNonregressionRatio {
            min: 0.95,
            min_pairs: 1,
            // Keep the transition ceiling out of this counterexample: the
            // root must fail because it has no comparable pair, even though
            // the child supplies a healthy one.
            max_identity_transitions_per_run: 10,
        };
        let result = evaluate_deterministic_with_session(
            &[criterion],
            &outcome_with_tools(&[]),
            Some(&sess),
        );

        assert!(!result[0].passed, "{:?}", result[0]);
        assert!(result[0].detail.contains("min_pairs_per_run=0"));
    }

    #[test]
    fn required_prompt_cache_scope_is_hard_and_scope_specific() {
        let check = |executions: &[&RunOutcome], scope| {
            evaluate_with_primary_executions(
                &[Criterion::PromptCacheReuseScope { scope }],
                &RunOutcome::new("aggregate"),
                None,
                executions,
            )
            .remove(0)
        };
        let cold = cache_request_outcome("r1", "t1", &[(10_000, 0, 2_000)]);
        let warm = cache_request_outcome("r2", "t2", &[(200, 9_800, 0)]);
        let conversation = PromptCacheReuseScope::ConversationTurns;
        let intra = PromptCacheReuseScope::IntraTurnRounds;
        let one = check(&[&cold], conversation);
        assert!(!one.passed);
        assert_eq!(one.severity, CriterionSeverity::Hard);
        let warm_result = check(&[&cold, &warm], conversation);
        assert!(warm_result.passed);
        let diagnostic: CacheScopeDiagnostic =
            serde_json::from_str(warm_result.full_detail.as_deref().unwrap()).unwrap();
        assert_eq!(diagnostic.observations, Some(2));
        assert_eq!(
            diagnostic.post_cold_cache_read_tokens.as_deref(),
            Some("9800")
        );
        assert_eq!(diagnostic.executions[1].cache_read_tokens, Some(9800));
        let mut pending = warm.clone();
        pending.explain_capture.as_mut().unwrap().snapshot_pending = true;
        let pending_result = check(&[&cold, &pending], conversation);
        assert!(!pending_result.passed);
        let diagnostic: CacheScopeDiagnostic =
            serde_json::from_str(pending_result.full_detail.as_deref().unwrap()).unwrap();
        assert!(diagnostic.observations.is_none());
        assert!(matches!(
            diagnostic.executions[1].capture,
            CacheScopeCaptureStatus::SnapshotPending
        ));
        assert!(
            !check(&[&cold, &warm], intra).passed,
            "different turns cannot prove intra-run reuse"
        );

        let same_turn_other_run = cache_request_outcome("r2", "t1", &[(200, 9_800, 0)]);
        assert!(
            !check(&[&cold, &same_turn_other_run], intra).passed,
            "different runs cannot supply one witness"
        );
        let mut resumed = cache_request_outcome("r1", "t1", &[(200, 9_800, 0)]);
        for event in &mut resumed.explain_capture.as_mut().unwrap().events {
            event.clock_domain_id = "resumed".into();
        }
        let resumed_result = check(&[&cold, &resumed], intra);
        assert!(resumed_result.passed, "{resumed_result:?}");
        assert!(resumed_result.detail.contains("observations=2"));
        assert!(resumed_result.detail.contains("cache_read_tokens=9800"));
        assert!(!check(&[&cold, &resumed], conversation).passed);

        let two_requests = cache_request_outcome("r", "t", &[(0, 0, 0), (200, 9_800, 0)]);
        assert!(
            check(&[&two_requests], intra).passed,
            "zero-input cold boundary must remain"
        );
        let missing = RunOutcome::new("m");
        for executions in [
            vec![&missing, &two_requests],
            vec![&cold, &cold],
            vec![&cold, &same_turn_other_run, &resumed],
        ] {
            let result = check(&executions, intra);
            assert!(!result.passed);
            assert!(result.detail.contains("evidence unavailable"), "{result:?}");
        }

        // Two physical attempts under one ModelRound are one request group.
        let mut physical_retry = cold.clone();
        let capture = physical_retry.explain_capture.as_mut().unwrap();
        let mut attempts: Vec<_> = capture
            .events
            .iter()
            .filter(|event| {
                event.kind == astra_turn_types::ExplainAnalyzeNodeKindV1::ProviderAttempt
            })
            .cloned()
            .collect();
        for event in &mut attempts {
            event.node_id = "physical-retry".into();
            event.event_id = format!("retry-{}", event.event_id);
            event.attempt_index = Some(1);
            if let Some(usage) = &mut event.usage {
                usage.cache_read_tokens = Some(100);
            }
            assert!(event.is_valid());
        }
        capture.events.extend(attempts);
        assert!(
            capture
                .canonical_graph()
                .unwrap()
                .primary_prompt_cache_request_groups()
                .is_some()
        );
        let result = check(&[&physical_retry], intra);
        assert!(!result.passed);
        assert!(result.detail.contains("observations=1"), "{result:?}");

        let fake_journal = mk_session(&[
            (
                "turn",
                serde_json::json!({"turn":1,"tokens_in":100,"cache_read_tokens":0}),
            ),
            (
                "turn",
                serde_json::json!({"turn":2,"tokens_in":0,"cache_read_tokens":100}),
            ),
        ]);
        let result = evaluate_deterministic_with_session(
            &[Criterion::PromptCacheReuseScope {
                scope: conversation,
            }],
            &RunOutcome::new("m"),
            Some(&fake_journal),
        );
        assert!(!result[0].passed);
        assert!(result[0].detail.contains("evidence unavailable"));
    }

    #[test]
    fn cache_read_witness_survives_unknown_creation_without_claiming_exact_input() {
        let mut cold = cache_request_outcome("r1", "t1", &[(315, 8_192, 0)]);
        let mut warm = cache_request_outcome("r2", "t2", &[(265, 8_448, 0)]);
        for outcome in [&mut cold, &mut warm] {
            for event in &mut outcome.explain_capture.as_mut().unwrap().events {
                if event.kind == astra_turn_types::ExplainAnalyzeNodeKindV1::ProviderAttempt
                    && let Some(usage) = &mut event.usage
                {
                    usage.basis = astra_turn_types::ExplainAnalyzeUsageBasisV1::ProviderPartial;
                    usage.cache_creation_tokens = None;
                }
            }
        }
        let criteria = [
            Criterion::PromptCacheReuseScope {
                scope: PromptCacheReuseScope::ConversationTurns,
            },
            Criterion::PromptCacheTokens {
                min_read: 16_000,
                min_creation: 0,
                max_creation: None,
            },
            Criterion::ProviderPromptCacheReadRatio {
                min: 0.5,
                warmup_turns: 0,
                warmup_rounds: 0,
            },
        ];
        let result = evaluate_with_primary_executions(
            &criteria,
            &RunOutcome::new("aggregate"),
            None,
            &[&cold, &warm],
        );
        assert!(result[0].passed, "{result:?}");
        assert!(result[1].passed, "{result:?}");
        assert!(!result[2].passed, "unknown creation cannot prove a ratio");

        let creation_bound = evaluate_with_primary_executions(
            &[Criterion::PromptCacheTokens {
                min_read: 16_000,
                min_creation: 0,
                max_creation: Some(25_000),
            }],
            &RunOutcome::new("aggregate"),
            None,
            &[&cold, &warm],
        );
        assert!(
            !creation_bound[0].passed,
            "unknown creation cannot meet a bound"
        );

        let mut missing_read = warm.clone();
        for event in &mut missing_read.explain_capture.as_mut().unwrap().events {
            if let Some(usage) = &mut event.usage {
                usage.cache_read_tokens = None;
            }
        }
        let missing = evaluate_with_primary_executions(
            &criteria[..2],
            &RunOutcome::new("aggregate"),
            None,
            &[&cold, &missing_read],
        );
        assert!(missing.iter().all(|result| !result.passed));
    }

    #[test]
    fn shipped_cache_cases_require_observed_reuse_on_every_warm_turn() {
        for name in [
            "cache_prefix_provider_stable_system",
            "cache_volatile_lane_stability",
        ] {
            let path =
                std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(format!("cases/{name}.yaml"));
            let case = crate::case::Case::from_path(&path).expect("load shipped cache case");
            let warm_steps = case.steps.iter().filter(|step| !step.criteria.is_empty());
            assert_eq!(warm_steps.clone().count(), 3);
            for step in warm_steps {
                // Even a small prefix can be correctly reused. Partial provider
                // evidence proves measured reads, but cannot prove an exact ratio.
                let mut partial = cache_request_outcome("warm", "turn", &[(10, 64, 0)]);
                for event in &mut partial.explain_capture.as_mut().unwrap().events {
                    if let Some(usage) = &mut event.usage {
                        usage.basis = astra_turn_types::ExplainAnalyzeUsageBasisV1::ProviderPartial;
                        usage.cache_creation_tokens = None;
                    }
                }
                let results = evaluate_deterministic_with_session(&step.criteria, &partial, None);
                assert!(
                    results
                        .iter()
                        .filter(|result| result.severity == CriterionSeverity::Hard)
                        .all(|result| result.passed),
                    "{name}: {results:?}"
                );
                let ratio = results
                    .iter()
                    .find(|result| {
                        matches!(
                            result.criterion,
                            Criterion::ProviderPromptCacheReadRatio { .. }
                        )
                    })
                    .expect("ratio diagnostic");
                assert_eq!(ratio.severity, CriterionSeverity::Soft);
                assert!(
                    !ratio.passed && ratio.detail.contains("evidence unavailable"),
                    "{ratio:?}"
                );
                let mut missing = partial.clone();
                for event in &mut missing.explain_capture.as_mut().unwrap().events {
                    if let Some(usage) = &mut event.usage {
                        usage.cache_read_tokens = None;
                    }
                }
                for invalid in [
                    cache_request_outcome("zero", "turn", &[(100, 0, 0)]),
                    missing,
                ] {
                    let results =
                        evaluate_deterministic_with_session(&step.criteria, &invalid, None);
                    assert!(
                        results
                            .iter()
                            .any(|result| !result.passed
                                && result.severity == CriterionSeverity::Hard),
                        "{name}: {results:?}"
                    );
                }
                let churn = cache_request_outcome("churn", "turn", &[(10, 64, 1_000)]);
                let results = evaluate_deterministic_with_session(&step.criteria, &churn, None);
                assert!(
                    results
                        .iter()
                        .any(|result| !result.passed && result.severity == CriterionSeverity::Soft),
                    "{name}: {results:?}"
                );
            }
        }
    }

    #[test]
    fn shipped_fanout_case_requires_all_exact_slots_from_canonical_adoption() {
        let case: crate::case::Case =
            serde_yaml_ng::from_str(include_str!("../cases/fanout_completion_truth.yaml")).unwrap();
        let adoption = case
            .criteria
            .iter()
            .filter_map(|criterion| match criterion {
                Criterion::ExecutionChildResultsAdopted {
                    children,
                    fanout_group,
                } => Some((children, fanout_group)),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(adoption.len(), 1);
        let (children, group) = adoption[0];
        assert!(
            matches!(group, Some(FanoutGroupSelector::Id(id)) if id == "fanout-completion-truth")
        );
        assert_eq!(children.len(), 3);
        for (index, token) in ["ALPHA", "BETA", "GAMMA"].into_iter().enumerate() {
            assert_eq!(children[index].slot_index, Some(index as u32));
            assert_eq!(children[index].model, "{{model}}");
            assert!(matches!(&children[index].expected_result,
                Some(ChildResultExpectation::Text(text)) if text == &format!("FANOUT-EVIDENCE-{token}")));
        }
    }

    #[test]
    fn diagnostic_budget_does_not_mask_functional_failure() {
        let mut outcome = outcome_with_tools(&[]);
        outcome.duration_ms = 49_489;
        let criteria = [
            Criterion::ExitCode { code: 0 },
            Criterion::DurationBetween {
                min_ms: 0,
                max_ms: 45_000,
            },
        ];
        for (exit_code, expected_hard_pass) in [(0, true), (1, false)] {
            outcome.exit_code = exit_code;
            let results = evaluate_deterministic_with_session(&criteria, &outcome, None);
            assert!(!results[1].passed);
            assert_eq!(results[1].severity, CriterionSeverity::Soft);
            assert_eq!(
                results
                    .iter()
                    .filter(|r| r.severity == CriterionSeverity::Hard)
                    .all(|r| r.passed),
                expected_hard_pass
            );
        }
    }

    #[test]
    fn shipped_cases_keep_uncalibrated_efficiency_budgets_diagnostic() {
        fn check(criteria: &[Criterion], required: bool, case: &str) {
            for criterion in criteria {
                match criterion {
                    Criterion::AllOf { criteria } | Criterion::AnyOf { criteria } => {
                        check(criteria, true, case);
                    }
                    Criterion::DurationBetween { .. }
                    | Criterion::TokensBetween { .. }
                    | Criterion::TurnRoundsBetween { .. } => {
                        assert!(
                            !required,
                            "{case}: efficiency budget inside hard combination"
                        );
                    }
                    Criterion::ToolsCountBetween { min, max } if min != max => {
                        assert!(!required, "{case}: tool budget inside hard combination");
                    }
                    _ => {}
                }
            }
        }
        fn visit(dir: &std::path::Path) {
            for case in crate::case::Case::load_dir(dir).expect("load shipped cases") {
                check(&case.criteria, false, &case.name);
                for step in &case.steps {
                    check(&step.criteria, false, &case.name);
                }
            }
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    visit(&path);
                }
            }
        }
        visit(&std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("cases"));
    }

    #[test]
    fn shipped_work_capability_case_keeps_partial_cache_evidence_diagnostic() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("cases/work_item_inherits_admitted_capability_journey.yaml");
        let case = crate::case::Case::from_path(&path).expect("load shipped Work capability case");
        let coverage = case
            .criteria
            .iter()
            .find(|criterion| {
                matches!(
                    criterion,
                    Criterion::ProviderStablePrefixCacheCoverage { .. }
                )
            })
            .expect("stable-prefix coverage diagnostic");
        assert_eq!(criterion_severity(coverage), CriterionSeverity::Quality);

        let cache_break_gate = case
            .criteria
            .iter()
            .find(|criterion| {
                matches!(criterion, Criterion::AllOf { criteria }
                    if criteria.iter().any(|inner| matches!(inner, Criterion::PipelineAlertCount { rule, .. } if rule == "prompt_cache_break")))
            })
            .expect("hard cache-break gate");
        assert_eq!(
            criterion_severity(cache_break_gate),
            CriterionSeverity::Hard
        );
        assert!(!matches!(cache_break_gate, Criterion::AllOf { criteria }
            if criteria.iter().any(|inner| matches!(inner, Criterion::ProviderStablePrefixCacheCoverage { .. }))));
    }

    #[test]
    fn deferred_work_creation_requires_observed_reads_without_inventing_creation() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("cases/work_auto_decomposition_journey.yaml");
        let case = crate::case::Case::from_path(&path).expect("load shipped Work case");
        let gate = case
            .criteria
            .iter()
            .find(|criterion| matches!(criterion, Criterion::AllOf { .. }))
            .expect("cache observation is a required case contract");
        assert!(validate_criterion(gate).is_ok());
        assert_eq!(criterion_severity(gate), CriterionSeverity::Hard);
        let no_alerts = mk_session(&[]);
        let mut observed = cache_request_outcome("run", "turn", &[(100, 0, 0)]);
        for event in &mut observed.explain_capture.as_mut().unwrap().events {
            if let Some(usage) = &mut event.usage {
                usage.basis = astra_turn_types::ExplainAnalyzeUsageBasisV1::ProviderPartial;
                usage.cache_creation_tokens = None;
            }
        }
        assert!(evaluate_one(gate, &observed, Some(&no_alerts)).passed);
        for event in &mut observed.explain_capture.as_mut().unwrap().events {
            if let Some(usage) = &mut event.usage {
                usage.cache_read_tokens = None;
            }
        }
        assert!(!evaluate_one(gate, &observed, Some(&no_alerts)).passed);
    }

    #[test]
    fn shipped_multi_turn_cache_case_gates_reads_without_exact_creation_usage() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("cases/pipeline_cache_hit_multi_turn.yaml");
        let case = crate::case::Case::from_path(&path).expect("load shipped cache case");
        let gate = case
            .criteria
            .iter()
            .find(|criterion| matches!(criterion, Criterion::AllOf { .. }))
            .expect("cache-read hard gate");
        let diagnostic = case
            .criteria
            .iter()
            .find(|criterion| {
                matches!(
                    criterion,
                    Criterion::PromptCacheTokens {
                        max_creation: Some(_),
                        ..
                    }
                )
            })
            .expect("cache-creation diagnostic");
        assert_eq!(criterion_severity(gate), CriterionSeverity::Hard);
        assert_eq!(criterion_severity(diagnostic), CriterionSeverity::Soft);

        let partial = |read| {
            let mut outcome = cache_request_outcome("run", "turn", &[(100, read, 0)]);
            for event in &mut outcome.explain_capture.as_mut().unwrap().events {
                if let Some(usage) = &mut event.usage {
                    usage.basis = astra_turn_types::ExplainAnalyzeUsageBasisV1::ProviderPartial;
                    usage.cache_creation_tokens = None;
                }
            }
            outcome
        };
        let strong = partial(10_000);
        assert!(evaluate_one(gate, &strong, None).passed);
        assert!(!evaluate_one(diagnostic, &strong, None).passed);
        assert!(!evaluate_one(gate, &partial(9_999), None).passed);
    }

    #[test]
    fn required_prompt_cache_scope_retains_witness_with_unknown_unrelated_usage() {
        let many = cache_request_outcome("r1", "t1", &[(0, 0, 0); 3]);
        let mut witness = cache_request_outcome("r2", "t2", &[(0, 0, 0), (0, 300, 0)]);
        for event in &mut witness.explain_capture.as_mut().unwrap().events {
            if event.round_index == Some(0)
                && let Some(usage) = &mut event.usage
            {
                usage.cache_read_tokens = None;
            }
        }
        let criterion = Criterion::PromptCacheReuseScope {
            scope: PromptCacheReuseScope::IntraTurnRounds,
        };
        let result = evaluate_with_primary_executions(
            std::slice::from_ref(&criterion),
            &RunOutcome::new("aggregate"),
            None,
            &[&many, &witness],
        );
        assert!(result[0].passed);
        assert!(
            result[0].detail.contains("observations=2"),
            "{:?}",
            result[0]
        );
        assert!(result[0].detail.contains("cache_read_tokens=300"));
        let mut unknown = cache_request_outcome("r3", "t3", &[(0, 0, 0)]);
        for event in &mut unknown.explain_capture.as_mut().unwrap().events {
            if let Some(usage) = &mut event.usage {
                usage.cache_read_tokens = None;
            }
        }
        let result = evaluate_with_primary_executions(
            &[criterion],
            &RunOutcome::new("aggregate"),
            None,
            &[&many, &witness, &unknown],
        );
        assert!(
            result[0].passed,
            "unknown unrelated counters must not erase a witness"
        );
    }

    #[test]
    fn required_cache_reuse_accepts_unknown_cold_usage_but_not_unknown_warm_usage() {
        let mut cold = cache_request_outcome("cold", "t1", &[(100, 0, 0)]);
        for event in &mut cold.explain_capture.as_mut().unwrap().events {
            if let Some(usage) = &mut event.usage {
                usage.cache_read_tokens = None;
            }
        }
        let warm = cache_request_outcome("warm", "t2", &[(100, 4864, 0)]);
        let criterion = Criterion::PromptCacheReuseScope {
            scope: PromptCacheReuseScope::ConversationTurns,
        };
        let check = |a: &RunOutcome, b: &RunOutcome| {
            evaluate_with_primary_executions(
                std::slice::from_ref(&criterion),
                &RunOutcome::new("aggregate"),
                None,
                &[a, b],
            )
            .remove(0)
        };
        assert!(check(&cold, &warm).passed);
        assert!(
            !check(&warm, &cold).passed,
            "cold hit cannot stand in for unknown warm usage"
        );
        let zero = cache_request_outcome("zero", "t2", &[(100, 0, 0)]);
        assert!(!check(&cold, &zero).passed, "unknown must not become a hit");
        let mut incomplete = cold.clone();
        incomplete
            .explain_capture
            .as_mut()
            .unwrap()
            .snapshot_pending = true;
        assert!(
            !check(&incomplete, &warm).passed,
            "cold capture integrity remains required"
        );
        let exact = Criterion::PromptCacheTokens {
            min_read: 1,
            min_creation: 0,
            max_creation: None,
        };
        assert!(
            !evaluate_with_primary_executions(
                &[exact],
                &RunOutcome::new("aggregate"),
                None,
                &[&cold, &warm],
            )[0]
            .passed,
            "exact total still requires complete measurement"
        );
    }

    #[test]
    fn provider_prompt_cache_read_ratio_is_token_weighted_and_counts_creation() {
        let out = cache_request_outcome("r", "t", &[(20, 980, 0), (0, 9_800, 220)]);
        let result = cache_ratio(&[&out], 0.98, 0, 0);
        assert!(!result.passed, "creation tokens are non-read input");
        assert!(result.detail.contains("97.82%"), "{}", result.detail);
    }

    #[test]
    fn provider_prompt_cache_read_ratio_uses_inclusive_input_without_inventing_pricing() {
        let measured = |total, read| {
            let mut out = cache_request_outcome("r", "t", &[(500, 0, 500), (0, 0, 0)]);
            for event in &mut out.explain_capture.as_mut().unwrap().events {
                if event.round_index == Some(1)
                    && let Some(usage) = &mut event.usage
                {
                    usage.basis = astra_turn_types::ExplainAnalyzeUsageBasisV1::ProviderPartial;
                    usage.fresh_input_tokens = None;
                    usage.cache_creation_tokens = None;
                    usage.measured_input_tokens = total;
                    usage.cache_read_tokens = read;
                }
            }
            out
        };
        let out = measured(Some(9_000), Some(8_000));
        assert_eq!(primary_execution_cache_usage(&[&out]), None);
        let total = primary_execution_cache_read(&[&out]).unwrap();
        assert_eq!(total.ratio(), Some(0.8));
        assert!(cache_ratio(&[&out], 0.8, 0, 0).passed);
        assert!(!cache_ratio(&[&out], 0.81, 0, 0).passed);
        assert!(cache_ratio(&[&out], 0.88, 0, 1).passed);

        let miss = measured(Some(9_000), Some(0));
        assert_eq!(
            primary_execution_cache_read(&[&miss]).unwrap().ratio(),
            Some(0.0)
        );
        for missing in [
            measured(None, Some(8_000)),
            measured(Some(9_000), None),
            measured(Some(7_999), Some(8_000)),
        ] {
            assert_eq!(primary_execution_cache_read(&[&missing]), None);
            assert!(!cache_ratio(&[&missing], 0.0, 0, 1).passed);
        }
    }

    #[test]
    fn provider_prompt_cache_read_ratio_fails_without_post_warmup_usage() {
        let out = cache_request_outcome("r", "t", &[(100, 0, 0)]);
        let result = cache_ratio(&[&out], 0.98, 1, 0);
        assert!(!result.passed);
        assert!(
            result.detail.contains("no provider usage after 1 warmup"),
            "{}",
            result.detail
        );
        let zero = cache_request_outcome("zero", "t", &[(0, 0, 0), (0, 0, 0)]);
        assert!(!cache_ratio(&[&zero], 0.0, 0, 1).passed);
    }

    #[test]
    fn provider_prompt_cache_read_ratio_rejects_journal_only_evidence() {
        let sess = mk_session(&[(
            "llm_round",
            serde_json::json!({
                "tokens_in":10,"cache_read_tokens":990,"cache_creation_tokens":0
            }),
        )]);
        let result = evaluate_deterministic_with_session(
            &[Criterion::ProviderPromptCacheReadRatio {
                min: 0.99,
                warmup_turns: 0,
                warmup_rounds: 0,
            }],
            &outcome_with_tools(&[]),
            Some(&sess),
        );
        assert!(!result[0].passed);
        assert!(result[0].detail.contains("evidence unavailable"));
    }

    #[test]
    fn provider_prompt_cache_round_warmup_measures_intra_turn_reuse() {
        let mut out = cache_request_outcome("r", "t", &[(10_000, 0, 0), (500, 9_500, 0)]);
        let capture = out.explain_capture.as_mut().unwrap();
        capture.events.extend(capture.events.clone());
        let result = cache_ratio(&[&out], 0.95, 0, 1);
        assert!(result.passed, "{result:?}");
        assert!(result.detail.contains("rounds=1"), "{}", result.detail);
        assert!(
            result.detail.contains("warmup_round=1"),
            "{}",
            result.detail
        );
    }

    #[test]
    fn provider_prompt_cache_round_mirrors_fail_closed_on_conflict() {
        let mut out = cache_request_outcome("r", "t", &[(10_000, 0, 0), (100, 9_900, 0)]);
        let capture = out.explain_capture.as_mut().unwrap();
        let mut conflicting = capture
            .events
            .iter()
            .find(|event| event.usage.is_some())
            .unwrap()
            .clone();
        conflicting.usage.as_mut().unwrap().cache_read_tokens = Some(100);
        capture.events.push(conflicting);
        for reverse in [false, true] {
            if reverse {
                out.explain_capture.as_mut().unwrap().events.reverse();
            }
            let result = cache_ratio(&[&out], 0.95, 0, 1);
            assert!(
                !result.passed,
                "cold conflicting evidence must not disappear in warmup"
            );
            assert!(
                result.detail.contains("evidence unavailable"),
                "{}",
                result.detail
            );
        }
    }

    #[test]
    fn provider_prompt_cache_ratio_rejects_ambiguous_warmup_units() {
        let criterion = Criterion::ProviderPromptCacheReadRatio {
            min: 0.95,
            warmup_turns: 1,
            warmup_rounds: 1,
        };
        let error = validate_criterion(&criterion).expect_err("warmup units must be explicit");
        assert!(
            error.contains("either warmup_turns or warmup_rounds"),
            "{error}"
        );
    }

    #[test]
    fn provider_prompt_cache_read_ratio_rejects_ambiguous_execution_coverage() {
        let cold = cache_request_outcome("r1", "t1", &[(100, 0, 0)]);
        let warm = cache_request_outcome("r2", "t2", &[(20, 980, 0)]);
        let repeated_turn = cache_request_outcome("r3", "t1", &[(20, 980, 0)]);
        let missing = RunOutcome::new("m");
        for executions in [
            vec![&cold, &cold],
            vec![&cold, &warm, &repeated_turn],
            vec![&missing, &warm],
        ] {
            let result = cache_ratio(&executions, 0.98, 1, 0);
            assert!(!result.passed);
            assert!(result.detail.contains("evidence unavailable"));
        }
        for session in [None, Some("different-session".to_owned())] {
            let mut other = warm.clone();
            other.session_id = session;
            assert!(
                cache_ratio(&[&cold, &other], 0.98, 1, 0)
                    .detail
                    .contains("evidence unavailable")
            );
        }
        let mut unknown = cold.clone();
        for event in &mut unknown.explain_capture.as_mut().unwrap().events {
            if let Some(usage) = &mut event.usage {
                usage.cache_creation_tokens = None;
            }
        }
        assert!(
            cache_ratio(&[&unknown, &warm], 0.98, 1, 0)
                .detail
                .contains("evidence unavailable")
        );
        let mut wrong_run = warm.clone();
        wrong_run.run_id = Some("unrelated".into());
        assert!(
            cache_ratio(&[&cold, &wrong_run], 0.98, 1, 0)
                .detail
                .contains("evidence unavailable")
        );
    }

    #[test]
    fn provider_prompt_cache_read_ratio_deduplicates_identical_canonical_mirrors() {
        let cold = cache_request_outcome("r1", "t1", &[(1_000, 0, 0)]);
        let mut warm = cache_request_outcome("r2", "t2", &[(20, 980, 0)]);
        let capture = warm.explain_capture.as_mut().unwrap();
        capture.events.extend(capture.events.clone());
        let result = cache_ratio(&[&cold, &warm], 0.98, 1, 0);
        assert!(result.passed, "{result:?}");
        assert!(result.detail.contains("turns=1"), "{}", result.detail);
    }

    #[test]
    fn provider_prompt_cache_warmup_skips_whole_user_turn_including_retry() {
        let cold = cache_request_outcome("r1", "t1", &[(500, 0, 0), (500, 0, 0)]);
        let mut retry = cache_request_outcome("r1", "t1", &[(500, 0, 0)]);
        for event in &mut retry.explain_capture.as_mut().unwrap().events {
            event.clock_domain_id = "resumed-clock".into();
        }
        let warm = cache_request_outcome("r3", "t2", &[(20, 980, 0)]);
        let result = cache_ratio(&[&cold, &retry, &warm], 0.98, 1, 0);
        assert!(result.passed, "{result:?}");
        assert!(result.detail.contains("turns=1"), "{}", result.detail);
        let result = cache_ratio(&[&cold, &retry, &warm], 0.98, 0, 1);
        assert!(!result.passed);
        assert!(result.detail.contains("rounds=3"), "{}", result.detail);
    }

    #[test]
    fn validate_tools_count_between_rejects_inverted_range() {
        let err = validate_criterion(&Criterion::ToolsCountBetween { min: 5, max: 2 })
            .expect_err("min>max should fail");
        assert!(err.contains("min (5) > max (2)"), "err = {err}");
    }

    #[test]
    fn validate_tools_count_between_accepts_equal_bounds() {
        // min == max means "exactly N calls" — a legitimate assertion.
        assert!(validate_criterion(&Criterion::ToolsCountBetween { min: 3, max: 3 }).is_ok());
    }

    #[test]
    fn validate_judger_rejects_out_of_range_threshold() {
        for t in [-0.1, 1.5, f64::NAN, f64::INFINITY] {
            let c = Criterion::Judger {
                question: "q".into(),
                threshold: t,
                model: None,
            };
            assert!(
                validate_criterion(&c).is_err(),
                "threshold {t} should fail validation"
            );
        }
    }

    #[test]
    fn validate_judger_accepts_boundary_thresholds() {
        for t in [0.0, 0.5, 1.0] {
            let c = Criterion::Judger {
                question: "q".into(),
                threshold: t,
                model: None,
            };
            assert!(validate_criterion(&c).is_ok(), "threshold {t} should pass");
        }
    }

    #[test]
    fn validate_composite_criteria_reject_nested_judger() {
        let judger = Criterion::Judger {
            question: "q".into(),
            threshold: 0.7,
            model: None,
        };

        let any_err = validate_criterion(&Criterion::AnyOf {
            criteria: vec![judger.clone()],
        })
        .expect_err("judger is evaluated by the runner and cannot be nested");
        assert!(any_err.contains("Judger"));

        let all_err = validate_criterion(&Criterion::AllOf {
            criteria: vec![judger],
        })
        .expect_err("judger is evaluated by the runner and cannot be nested");
        assert!(all_err.contains("Judger"));
    }

    #[test]
    fn validate_composite_criteria_rejects_excessive_depth() {
        let mut criterion = Criterion::ExitCode { code: 0 };
        for _ in 0..=MAX_COMPOSITE_DEPTH {
            criterion = Criterion::AnyOf {
                criteria: vec![criterion],
            };
        }

        let err = validate_criterion(&criterion).expect_err("over-depth composite should fail");
        assert!(err.contains("max composite depth"), "err = {err}");
    }

    #[test]
    fn semantic_child_adoption_requires_unambiguous_hard_judger_companion() {
        let adoption: Criterion = serde_yaml_ng::from_str(
            "type: execution_child_results_adopted\nchildren:\n  - model: test-model\n",
        )
        .unwrap();
        let hard = Criterion::HardJudger {
            question: "Does the child answer the task?".into(),
            threshold: 0.7,
            model: None,
        };
        assert!(semantic_child_adoption(&[adoption.clone(), hard.clone()]).is_some());
        assert!(validate_criteria(&[adoption.clone(), hard.clone()]).is_ok());
        assert!(validate_criteria(std::slice::from_ref(&adoption)).is_err());
        assert!(validate_criteria(&[adoption.clone(), adoption.clone(), hard.clone()]).is_err());
        assert!(
            validate_criteria(&[
                Criterion::AnyOf {
                    criteria: vec![adoption],
                },
                hard,
            ])
            .is_err()
        );
    }

    #[test]
    fn validate_session_event_count_rejects_unbounded_min_zero() {
        let err = validate_criterion(&Criterion::SessionEventCount {
            event_type: "llm_round".into(),
            min: 0,
            max: None,
            json_match: None,
            optional: false,
        })
        .expect_err("min=0 is trivially-true — should reject");
        assert!(err.contains("min=0 requires max"));
    }

    #[test]
    fn session_event_count_can_prove_no_child_start() {
        let session = mk_session(&[("llm_round", serde_json::json!({}))]);
        let criterion = Criterion::SessionEventCount {
            event_type: "agent_spawned".into(),
            min: 0,
            max: Some(0),
            json_match: None,
            optional: false,
        };
        validate_criterion(&criterion).expect("bounded absence check");
        let result = evaluate_deterministic_with_session(
            std::slice::from_ref(&criterion),
            &outcome_with_tools(&[]),
            Some(&session),
        );
        assert!(result[0].passed, "{}", result[0].detail);
        let started = mk_session(&[("agent_spawned", serde_json::json!({}))]);
        let result = evaluate_deterministic_with_session(
            &[criterion],
            &outcome_with_tools(&[]),
            Some(&started),
        );
        assert!(!result[0].passed, "{}", result[0].detail);
    }

    #[test]
    fn validate_stderr_matches_rejects_bad_regex() {
        let err = validate_criterion(&Criterion::StderrMatches {
            pattern: "(".into(),
        })
        .expect_err("bad regex should fail at load");
        assert!(err.contains("invalid regex"));
    }

    #[test]
    fn validate_journal_tool_count_rejects_partial_or_invalid_structural_filter() {
        let partial = Criterion::JournalToolCallCount {
            ok: None,
            name: "agent_fanout".into(),
            min: 1,
            max: 1,
            root_only: false,
            document: Some(JournalToolDocument::Arguments),
            path: Some("/action".into()),
            equals: None,
        };
        assert!(
            validate_criterion(&partial)
                .expect_err("partial predicate must fail closed")
                .contains("requires document, path, and equals together")
        );

        let invalid_pointer = Criterion::JournalToolCallCount {
            ok: None,
            name: "agent_fanout".into(),
            min: 1,
            max: 1,
            root_only: false,
            document: Some(JournalToolDocument::Arguments),
            path: Some("action".into()),
            equals: Some(serde_json::json!("start")),
        };
        assert!(
            validate_criterion(&invalid_pointer)
                .expect_err("non-pointer path must fail closed")
                .contains("JSON pointer")
        );
    }

    #[test]
    fn validate_journal_tool_outcome_count_rejects_invalid_bounds() {
        let err = validate_criterion(&Criterion::JournalToolOutcomeCount {
            name: "start_work".into(),
            ok: false,
            min: 2,
            max: 1,
        })
        .expect_err("inverted typed-outcome bounds must fail at case load");
        assert!(err.contains("min (2) > max (1)"), "{err}");
    }

    #[test]
    fn validate_journal_tool_success_ratio_rejects_invalid_contract() {
        assert!(
            validate_criterion(&Criterion::JournalToolSuccessRatio {
                min: 1.01,
                min_calls: 1,
                allowed_failures: 0,
            })
            .is_err()
        );
        assert!(
            validate_criterion(&Criterion::JournalToolSuccessRatio {
                min: 0.8,
                min_calls: 0,
                allowed_failures: 0,
            })
            .is_err()
        );
        assert!(
            validate_criterion(&Criterion::JournalToolSuccessRatio {
                min: 0.8,
                min_calls: 1,
                allowed_failures: 1,
            })
            .is_err()
        );
    }

    #[test]
    fn validate_rejects_empty_tool_name_and_empty_needle() {
        assert!(validate_criterion(&Criterion::ToolCalled { name: "   ".into() }).is_err());
        assert!(
            validate_criterion(&Criterion::JournalToolCalled {
                name: "".into(),
                optional: false
            })
            .is_err()
        );
        assert!(validate_criterion(&Criterion::TextContains { needle: "".into() }).is_err());
    }

    #[test]
    fn validate_criteria_reports_one_based_index_for_first_offender() {
        let criteria = vec![
            Criterion::ExitCode { code: 0 },
            Criterion::ToolsCountBetween { min: 5, max: 2 },
            Criterion::ExitCode { code: 1 }, // would also pass validation
        ];
        let err = validate_criteria(&criteria).expect_err("second criterion is bad");
        assert!(err.contains("criteria[2]"), "1-based index expected: {err}");
        assert!(err.contains("min (5) > max (2)"));
    }

    #[test]
    fn tokens_between_passes_in_range() {
        let mut out = RunOutcome::new("m");
        out.prompt_tokens = 100;
        out.completion_tokens = 200;
        let r = evaluate_deterministic(&[Criterion::TokensBetween { min: 200, max: 400 }], &out);
        assert!(r[0].passed, "{}", r[0].detail);
    }

    #[test]
    fn tokens_between_fails_over_max() {
        let mut out = RunOutcome::new("m");
        out.prompt_tokens = 5000;
        out.completion_tokens = 5000;
        let r = evaluate_deterministic(&[Criterion::TokensBetween { min: 0, max: 1000 }], &out);
        assert!(!r[0].passed);
        assert!(r[0].detail.contains("10000"));
    }

    #[test]
    fn duration_between_passes_in_range() {
        let mut out = RunOutcome::new("m");
        out.duration_ms = 5000;
        let r = evaluate_deterministic(
            &[Criterion::DurationBetween {
                min_ms: 1000,
                max_ms: 10000,
            }],
            &out,
        );
        assert!(r[0].passed);
    }

    #[test]
    fn duration_between_fails_too_slow() {
        let mut out = RunOutcome::new("m");
        out.duration_ms = 60000;
        let r = evaluate_deterministic(
            &[Criterion::DurationBetween {
                min_ms: 0,
                max_ms: 30000,
            }],
            &out,
        );
        assert!(!r[0].passed);
        assert!(r[0].detail.contains("60000"));
    }

    #[test]
    fn tool_sequence_passes_subsequence() {
        let out = RunOutcome::new("m").with_tools_used(vec![
            "bash".into(),
            "read_file".into(),
            "bash".into(),
            "str_replace".into(),
        ]);
        let r = evaluate_deterministic(
            &[Criterion::ToolSequence {
                tools: vec!["read_file".into(), "str_replace".into()],
            }],
            &out,
        );
        assert!(r[0].passed, "{}", r[0].detail);
    }

    #[test]
    fn tool_sequence_fails_wrong_order() {
        let out =
            RunOutcome::new("m").with_tools_used(vec!["str_replace".into(), "read_file".into()]);
        let r = evaluate_deterministic(
            &[Criterion::ToolSequence {
                tools: vec!["read_file".into(), "str_replace".into()],
            }],
            &out,
        );
        assert!(!r[0].passed);
    }

    #[test]
    fn tool_sequence_fails_missing_tool() {
        let out = RunOutcome::new("m").with_tools_used(vec!["bash".into()]);
        let r = evaluate_deterministic(
            &[Criterion::ToolSequence {
                tools: vec!["read_file".into(), "str_replace".into()],
            }],
            &out,
        );
        assert!(!r[0].passed);
        assert!(r[0].detail.contains("matched 0/2"));
    }

    #[test]
    fn journal_tool_sequence_proves_durable_lifecycle_order() {
        let session = mk_session(&[(
            "turn",
            serde_json::json!({
                "tool_calls": [
                    {"tool_call_id": "work", "name": "start_work", "args": "{}"},
                    {"tool_call_id": "delegate", "name": "agent", "args": "{}"}
                ]
            }),
        )]);
        let outcome = outcome_with_tools(&[]);
        let required = Criterion::JournalToolSequence {
            tools: vec!["start_work".into(), "agent".into()],
        };
        let passed = evaluate_deterministic_with_session(
            std::slice::from_ref(&required),
            &outcome,
            Some(&session),
        );
        assert!(passed[0].passed, "{}", passed[0].detail);

        let reversed = evaluate_deterministic_with_session(
            &[Criterion::JournalToolSequence {
                tools: vec!["agent".into(), "start_work".into()],
            }],
            &outcome,
            Some(&session),
        );
        assert!(!reversed[0].passed, "{}", reversed[0].detail);

        let missing_capture = evaluate_deterministic(std::slice::from_ref(&required), &outcome);
        assert!(!missing_capture[0].passed);
    }

    #[test]
    fn journal_tool_precedence_rejects_delegation_before_work_exists() {
        let ordered = mk_session(&[(
            "turn",
            serde_json::json!({
                "tool_calls": [
                    {"tool_call_id": "work", "name": "start_work", "args": "{}"},
                    {"tool_call_id": "delegate", "name": "agent", "args": "{}"}
                ]
            }),
        )]);
        let unordered = mk_session(&[(
            "turn",
            serde_json::json!({
                "tool_calls": [
                    {"tool_call_id": "delegate", "name": "agent", "args": "{}"},
                    {"tool_call_id": "work", "name": "start_work", "args": "{}"}
                ]
            }),
        )]);
        let criterion = Criterion::JournalToolPrecedence {
            predecessor: "start_work".into(),
            successor: "agent".into(),
        };
        let outcome = outcome_with_tools(&[]);
        assert!(
            evaluate_deterministic_with_session(
                std::slice::from_ref(&criterion),
                &outcome,
                Some(&ordered),
            )[0]
            .passed
        );
        let rejected = evaluate_deterministic_with_session(
            std::slice::from_ref(&criterion),
            &outcome,
            Some(&unordered),
        );
        assert!(!rejected[0].passed);
        assert!(rejected[0].detail.contains("before start_work"));
    }

    #[test]
    fn journal_work_item_execution_proves_durable_ownership_not_prose() {
        let owned = mk_session(&[(
            "turn",
            serde_json::json!({
                "tool_calls": [
                    {
                        "tool_call_id": "work",
                        "name": "start_work",
                        "ok": true,
                        "result": {
                            "status": "started",
                            "declared_tasks": [{"item_id": "inspect", "item_revision": 3}],
                            "runnable_items": [{"item_id": "inspect", "item_revision": 3}]
                        }
                    },
                    {
                        "tool_call_id": "execute",
                        "name": "run_next_work_item",
                        "ok": true,
                        "args": {},
                        "result": {
                            "status": "assigned",
                            "item_id": "inspect", "item_revision": 3
                        }
                    },
                    {
                        "tool_call_id": "settle",
                        "name": "settle_work_item",
                        "ok": true,
                        "result": {
                            "status": "recorded",
                            "item_id": "inspect", "item_revision": 3,
                            "outcome": "delivered"
                        }
                    }
                ]
            }),
        )]);
        let criterion = Criterion::JournalWorkItemExecutionFromStart {
            min_distinct_items: 1,
        };
        let outcome = outcome_with_tools(&[]);
        let passed = evaluate_deterministic_with_session(
            std::slice::from_ref(&criterion),
            &outcome,
            Some(&owned),
        );
        assert!(passed[0].passed, "{}", passed[0].detail);

        let requires_two = Criterion::JournalWorkItemExecutionFromStart {
            min_distinct_items: 2,
        };
        let insufficient =
            evaluate_deterministic_with_session(&[requires_two], &outcome, Some(&owned));
        assert!(!insufficient[0].passed, "{}", insufficient[0].detail);
        assert!(insufficient[0].detail.contains("only 1 distinct"));

        let missing_server_receipt = mk_session(&[(
            "turn",
            serde_json::json!({
                "tool_calls": [
                    {
                        "tool_call_id": "work",
                        "name": "start_work",
                        "result": {
                            "status": "started",
                            "runnable_items": [{"item_id": "task-1", "item_revision": 1}],
                            "initial_task": {
                                "status": "assigned",
                                "item_id": "task-1", "item_revision": 1
                            }
                        }
                    },
                    {
                        "tool_call_id": "settle",
                        "name": "settle_work_item",
                        "result": {
                            "status": "recorded",
                            "item_id": "task-1", "item_revision": 1
                        }
                    }
                ]
            }),
        )]);
        let rejected = evaluate_deterministic_with_session(
            std::slice::from_ref(&criterion),
            &outcome,
            Some(&missing_server_receipt),
        );
        assert!(!rejected[0].passed, "{}", rejected[0].detail);
        assert!(
            rejected[0]
                .detail
                .contains("omitted its server-issued declared task identities")
        );

        let atomically_advanced = mk_session(&[(
            "turn",
            serde_json::json!({
                "tool_calls": [
                    {
                        "tool_call_id": "work",
                        "name": "start_work",
                        "result": {
                            "status": "started",
                            "declared_tasks": [
                                {"item_id": "task-1", "item_revision": 1},
                                {"item_id": "task-2", "item_revision": 1}
                            ],
                            "runnable_items": [{"item_id": "task-1", "item_revision": 1}],
                            "initial_task": {
                                "status": "assigned",
                                "item_id": "task-1", "item_revision": 1
                            }
                        }
                    },
                    {
                        "tool_call_id": "settle-and-advance",
                        "name": "settle_work_item",
                        "result": {
                            "status": "recorded",
                            "item_id": "task-1", "item_revision": 1,
                            "next_task": {
                                "status": "assigned",
                                "item_id": "task-2", "item_revision": 1
                            }
                        }
                    },
                    {
                        "tool_call_id": "settle-final",
                        "name": "settle_work_item",
                        "result": {
                            "status": "recorded",
                            "item_id": "task-2", "item_revision": 1,
                            "next_task": null
                        }
                    }
                ]
            }),
        )]);
        let advanced = evaluate_deterministic_with_session(
            &[Criterion::JournalWorkItemExecutionFromStart {
                min_distinct_items: 2,
            }],
            &outcome,
            Some(&atomically_advanced),
        );
        assert!(advanced[0].passed, "{}", advanced[0].detail);

        let idempotently_resumed = mk_session(&[(
            "turn",
            serde_json::json!({
                "tool_calls": [
                    {
                        "tool_call_id": "work",
                        "name": "start_work",
                        "result": {
                            "status": "started",
                            "declared_tasks": [{"item_id": "task-1", "item_revision": 1}],
                            "runnable_items": [{"item_id": "task-1", "item_revision": 1}],
                            "initial_task": {
                                "status": "assigned",
                                "item_id": "task-1", "item_revision": 1
                            }
                        }
                    },
                    {
                        "tool_call_id": "resume",
                        "name": "run_next_work_item",
                        "result": {
                            "status": "assigned",
                            "execution": "primary_session_resumed",
                            "item_id": "task-1", "item_revision": 1
                        }
                    },
                    {
                        "tool_call_id": "settle",
                        "name": "settle_work_item",
                        "result": {
                            "status": "recorded",
                            "item_id": "task-1", "item_revision": 1
                        }
                    }
                ]
            }),
        )]);
        let resumed = evaluate_deterministic_with_session(
            &[Criterion::JournalWorkItemExecutionFromStart {
                min_distinct_items: 1,
            }],
            &outcome,
            Some(&idempotently_resumed),
        );
        assert!(resumed[0].passed, "{}", resumed[0].detail);

        let undeclared_successor = mk_session(&[(
            "turn",
            serde_json::json!({
                "tool_calls": [
                    {
                        "tool_call_id": "work",
                        "name": "start_work",
                        "result": {
                            "status": "started",
                            "declared_tasks": [{"item_id": "task-1", "item_revision": 1}],
                            "runnable_items": [{"item_id": "task-1", "item_revision": 1}],
                            "initial_task": {
                                "status": "assigned",
                                "item_id": "task-1", "item_revision": 1
                            }
                        }
                    },
                    {
                        "tool_call_id": "settle-and-invent",
                        "name": "settle_work_item",
                        "result": {
                            "status": "recorded",
                            "item_id": "task-1", "item_revision": 1,
                            "next_task": {
                                "status": "assigned",
                                "item_id": "invented", "item_revision": 1
                            }
                        }
                    },
                    {
                        "tool_call_id": "settle-invented",
                        "name": "settle_work_item",
                        "result": {
                            "status": "recorded",
                            "item_id": "invented", "item_revision": 1
                        }
                    }
                ]
            }),
        )]);
        let rejected = evaluate_deterministic_with_session(
            &[Criterion::JournalWorkItemExecutionFromStart {
                min_distinct_items: 1,
            }],
            &outcome,
            Some(&undeclared_successor),
        );
        assert!(!rejected[0].passed, "{}", rejected[0].detail);
        assert!(
            rejected[0]
                .detail
                .contains("undeclared WorkItem invented@1")
        );

        let wrong_revision = mk_session(&[(
            "turn",
            serde_json::json!({
                "tool_calls": [
                    {
                        "tool_call_id": "work",
                        "name": "start_work",
                        "result": {
                            "status": "started",
                            "declared_tasks": [{"item_id": "inspect", "item_revision": 3}],
                            "runnable_items": [{"item_id": "inspect", "item_revision": 3}]
                        }
                    },
                    {
                        "tool_call_id": "execute",
                        "name": "run_next_work_item",
                        "args": {},
                        "result": {
                            "status": "assigned",
                            "item_id": "inspect", "item_revision": 2
                        },
                    },
                    {
                        "tool_call_id": "settle",
                        "name": "settle_work_item",
                        "result": {
                            "status": "recorded",
                            "item_id": "inspect", "item_revision": 2,
                            "outcome": "delivered"
                        }
                    }
                ]
            }),
        )]);
        let rejected =
            evaluate_deterministic_with_session(&[criterion], &outcome, Some(&wrong_revision));
        assert!(!rejected[0].passed, "{}", rejected[0].detail);
        assert!(rejected[0].detail.contains("inspect@2"));

        let abandoned = mk_session(&[(
            "turn",
            serde_json::json!({
                "tool_calls": [
                    {
                        "tool_call_id": "work",
                        "name": "start_work",
                        "result": {
                            "status": "started",
                            "declared_tasks": [{"item_id": "inspect", "item_revision": 3}],
                            "runnable_items": [{"item_id": "inspect", "item_revision": 3}]
                        }
                    },
                    {
                        "tool_call_id": "execute",
                        "name": "run_next_work_item",
                        "result": {
                            "status": "assigned",
                            "item_id": "inspect", "item_revision": 3
                        }
                    }
                ]
            }),
        )]);
        let rejected = evaluate_deterministic_with_session(
            &[Criterion::JournalWorkItemExecutionFromStart {
                min_distinct_items: 1,
            }],
            &outcome,
            Some(&abandoned),
        );
        assert!(!rejected[0].passed, "{}", rejected[0].detail);
        assert!(rejected[0].detail.contains("assigned but never settled"));

        let mismatched_settlement = mk_session(&[(
            "turn",
            serde_json::json!({
                "tool_calls": [
                    {
                        "tool_call_id": "work",
                        "name": "start_work",
                        "result": {
                            "status": "started",
                            "declared_tasks": [{"item_id": "inspect", "item_revision": 3}],
                            "runnable_items": [{"item_id": "inspect", "item_revision": 3}]
                        }
                    },
                    {
                        "tool_call_id": "execute",
                        "name": "run_next_work_item",
                        "result": {
                            "status": "assigned",
                            "item_id": "inspect", "item_revision": 3
                        }
                    },
                    {
                        "tool_call_id": "settle",
                        "name": "settle_work_item",
                        "result": {
                            "status": "recorded",
                            "item_id": "other", "item_revision": 1
                        }
                    }
                ]
            }),
        )]);
        let rejected = evaluate_deterministic_with_session(
            &[Criterion::JournalWorkItemExecutionFromStart {
                min_distinct_items: 1,
            }],
            &outcome,
            Some(&mismatched_settlement),
        );
        assert!(!rejected[0].passed, "{}", rejected[0].detail);
        assert!(
            rejected[0]
                .detail
                .contains("does not match active assignment")
        );
    }

    #[test]
    fn journal_work_item_execution_reports_unsettled_assignment() {
        let capture = mk_session(&[
            (
                "llm_round",
                serde_json::json!({
                    "round": 0,
                    "metadata": {
                        "purpose": "primary_agent",
                        "visible_tools": ["start_work", "web_fetch"]
                    },
                    "tool_calls": [{
                        "tool_call_id": "start",
                        "name": "start_work",
                        "ok": true,
                        "result": {
                            "status": "started",
                            "declared_tasks": [{"item_id": "task-1", "item_revision": 1}],
                            "runnable_items": [{"item_id": "task-1", "item_revision": 1}],
                            "initial_task": {
                                "status": "assigned",
                                "item_id": "task-1",
                                "item_revision": 1
                            }
                        }
                    }]
                }),
            ),
            (
                "llm_round",
                serde_json::json!({
                    "round": 1,
                    "metadata": {
                        "purpose": "primary_agent",
                        "visible_tools": ["web_fetch", "tool_search"]
                    },
                    "tool_calls": []
                }),
            ),
        ]);
        let result = evaluate_deterministic_with_session(
            &[Criterion::JournalWorkItemExecutionFromStart {
                min_distinct_items: 1,
            }],
            &outcome_with_tools(&[]),
            Some(&capture),
        );

        assert!(!result[0].passed, "{result:?}");
        assert!(
            result[0].detail.contains("assigned but never settled"),
            "the lifecycle oracle must report the durable unfinished assignment: {result:?}"
        );
    }

    #[test]
    fn journal_work_item_execution_accepts_typed_deferred_settlement_discovery() {
        let capture = mk_session(&[
            (
                "llm_round",
                serde_json::json!({
                    "round": 0,
                    "metadata": {
                        "purpose": "primary_agent",
                        "visible_tools": ["start_work", "web_fetch"]
                    },
                    "tool_calls": [{
                        "tool_call_id": "start",
                        "name": "start_work",
                        "ok": true,
                        "result": {
                            "status": "started",
                            "declared_tasks": [{"item_id": "task-1", "item_revision": 1}],
                            "runnable_items": [{"item_id": "task-1", "item_revision": 1}],
                            "initial_task": {"status": "assigned", "item_id": "task-1", "item_revision": 1}
                        }
                    }]
                }),
            ),
            (
                "llm_round",
                serde_json::json!({
                    "round": 1,
                    "metadata": {
                        "purpose": "primary_agent",
                        "visible_tools": ["web_fetch", "tool_search"]
                    },
                    "tool_calls": [{
                        "tool_call_id": "discover-settle",
                        "name": "tool_search",
                        "ok": true,
                        "result": {
                            "matches": [{"name": "settle_work_item"}],
                            "missing": []
                        }
                    }]
                }),
            ),
            (
                "llm_round",
                serde_json::json!({
                    "round": 2,
                    "metadata": {
                        "purpose": "primary_agent",
                        "visible_tools": ["web_fetch", "tool_search"]
                    },
                    "tool_calls": [{
                        "tool_call_id": "settle",
                        "name": "settle_work_item",
                        "ok": true,
                        "result": {
                            "status": "recorded",
                            "item_id": "task-1",
                            "item_revision": 1,
                            "outcome": "delivered"
                        }
                    }]
                }),
            ),
        ]);
        let outcome = outcome_with_tools(&[]);
        let result = evaluate_deterministic_with_session(
            &[Criterion::JournalWorkItemExecutionFromStart {
                min_distinct_items: 1,
            }],
            &outcome,
            Some(&capture),
        );
        assert!(
            result[0].passed,
            "deferred settlement discovery is typed evidence: {result:?}"
        );
    }

    #[test]
    fn journal_work_item_execution_retains_typed_discovery_across_empty_round() {
        let capture = mk_session(&[
            (
                "llm_round",
                serde_json::json!({
                    "round": 0,
                    "metadata": {
                        "purpose": "primary_agent",
                        "visible_tools": ["start_work", "web_fetch"]
                    },
                    "tool_calls": [{
                        "tool_call_id": "start",
                        "name": "start_work",
                        "ok": true,
                        "result": {
                            "status": "started",
                            "declared_tasks": [{"item_id": "task-1", "item_revision": 1}],
                            "runnable_items": [{"item_id": "task-1", "item_revision": 1}],
                            "initial_task": {"status": "assigned", "item_id": "task-1", "item_revision": 1}
                        }
                    }]
                }),
            ),
            (
                "llm_round",
                serde_json::json!({
                    "round": 1,
                    "metadata": {
                        "purpose": "primary_agent",
                        "visible_tools": ["web_fetch", "tool_search"]
                    },
                    "tool_calls": [{
                        "tool_call_id": "discover-settle",
                        "name": "tool_search",
                        "ok": true,
                        "result": {"matches": [{"name": "settle_work_item"}], "missing": []}
                    }]
                }),
            ),
            (
                "llm_round",
                serde_json::json!({
                    "round": 2,
                    "metadata": {
                        "purpose": "primary_agent",
                        "visible_tools": ["web_fetch", "tool_search"]
                    },
                    "tool_calls": []
                }),
            ),
            (
                "llm_round",
                serde_json::json!({
                    "round": 3,
                    "metadata": {
                        "purpose": "primary_agent",
                        "visible_tools": ["web_fetch", "tool_search"]
                    },
                    "tool_calls": [{
                        "tool_call_id": "settle",
                        "name": "settle_work_item",
                        "ok": true,
                        "result": {
                            "status": "recorded",
                            "item_id": "task-1",
                            "item_revision": 1,
                            "outcome": "delivered"
                        }
                    }]
                }),
            ),
        ]);
        let result = evaluate_deterministic_with_session(
            &[Criterion::JournalWorkItemExecutionFromStart {
                min_distinct_items: 1,
            }],
            &outcome_with_tools(&[]),
            Some(&capture),
        );
        assert!(
            result[0].passed,
            "typed availability must survive an empty continuation: {result:?}"
        );
    }

    #[test]
    fn journal_work_item_execution_does_not_treat_unrelated_call_as_settlement_surface() {
        let capture = mk_session(&[
            (
                "llm_round",
                serde_json::json!({
                    "round": 0,
                    "metadata": {
                        "purpose": "primary_agent",
                        "visible_tools": ["start_work", "web_fetch"]
                    },
                    "tool_calls": [{
                        "tool_call_id": "start",
                        "name": "start_work",
                        "ok": true,
                        "result": {
                            "status": "started",
                            "declared_tasks": [{"item_id": "task-1", "item_revision": 1}],
                            "runnable_items": [{"item_id": "task-1", "item_revision": 1}],
                            "initial_task": {"status": "assigned", "item_id": "task-1", "item_revision": 1}
                        }
                    }]
                }),
            ),
            (
                "llm_round",
                serde_json::json!({
                    "round": 1,
                    "metadata": {
                        "purpose": "primary_agent",
                        "visible_tools": ["web_fetch", "tool_search"]
                    },
                    "tool_calls": [{
                        "tool_call_id": "fetch",
                        "name": "web_fetch",
                        "ok": true,
                        "result": {"status": "ok"}
                    }]
                }),
            ),
            (
                "llm_round",
                serde_json::json!({
                    "round": 2,
                    "metadata": {
                        "purpose": "primary_agent",
                        "visible_tools": ["web_fetch", "tool_search"]
                    },
                    "tool_calls": []
                }),
            ),
        ]);
        let result = evaluate_deterministic_with_session(
            &[Criterion::JournalWorkItemExecutionFromStart {
                min_distinct_items: 1,
            }],
            &outcome_with_tools(&[]),
            Some(&capture),
        );
        assert!(
            !result[0].passed,
            "unrelated execution must not prove settlement: {result:?}"
        );
        assert!(
            result[0].detail.contains("assigned but never settled"),
            "must report the missing durable settlement, not infer it from an unrelated tool: {result:?}"
        );
    }

    #[test]
    fn journal_work_graph_patch_proves_accepted_structural_replan() {
        let capture = mk_session(&[(
            "turn",
            serde_json::json!({
                "tool_calls": [
                    {
                        "tool_call_id": "start",
                        "name": "start_work",
                        "ok": true,
                        "result": {"status": "started"}
                    },
                    {
                        "tool_call_id": "replan",
                        "name": "propose_work_plan",
                        "ok": true,
                        "args": {
                            "additions": [{"item_id": "replacement"}],
                            "revisions": [
                                {"item_id": "obsolete", "declaration_state": "cancelled"}
                            ],
                            "dependencies": [],
                            "dependency_removals": [{"predecessor_item_id": "obsolete"}]
                        },
                        "result": {"status": "accepted", "result_graph_revision": 2}
                    }
                ]
            }),
        )]);
        let criterion = Criterion::JournalWorkGraphPatch {
            require_addition: true,
            require_active_revision: false,
            require_retired_revision: true,
            require_cancelled_revision: false,
            require_superseded_revision: false,
            require_dependency_change: true,
            require_atomic_retire_and_add: true,
        };
        let outcome = outcome_with_tools(&[]);
        let passed = evaluate_deterministic_with_session(
            std::slice::from_ref(&criterion),
            &outcome,
            Some(&capture),
        );
        assert!(passed[0].passed, "{}", passed[0].detail);

        let before_work = mk_session(&[(
            "turn",
            serde_json::json!({
                "tool_calls": [{
                    "tool_call_id": "replan",
                    "name": "propose_work_plan",
                    "ok": true,
                    "args": {
                        "additions": [{"item_id": "replacement"}],
                        "revisions": [],
                        "dependencies": [],
                        "dependency_removals": []
                    },
                    "result": {"status": "accepted"}
                }]
            }),
        )]);
        let rejected = evaluate_deterministic_with_session(
            &[Criterion::JournalWorkGraphPatch {
                require_addition: true,
                require_active_revision: false,
                require_retired_revision: false,
                require_cancelled_revision: false,
                require_superseded_revision: false,
                require_dependency_change: false,
                require_atomic_retire_and_add: false,
            }],
            &outcome,
            Some(&before_work),
        );
        assert!(!rejected[0].passed, "{}", rejected[0].detail);
        assert!(rejected[0].detail.contains("before canonical Work"));
    }

    #[test]
    fn journal_work_graph_patch_accepts_atomic_admission_mutation() {
        let capture = mk_session(&[(
            "turn",
            serde_json::json!({
                "tool_calls": [{
                    "tool_call_id": "start",
                    "name": "start_work",
                    "ok": true,
                    "result": {
                        "status": "started",
                        "declared_tasks": [
                            {"item_id": "task-1", "item_revision": 1},
                            {"item_id": "task-2", "item_revision": 1}
                        ],
                        "task_board_update": {
                            "kind": "snapshot",
                            "graph_revision": 3,
                            "tasks": [
                                {"item_id": "root", "item_revision": 1, "declaration_state": "active"},
                                {"item_id": "task-1", "item_revision": 1, "declaration_state": "active"},
                                {"item_id": "task-2", "item_revision": 2, "declaration_state": "cancelled"},
                                {"item_id": "replacement-1", "item_revision": 1, "declaration_state": "active"}
                            ]
                        }
                    }
                }]
            }),
        )]);
        let result = evaluate_deterministic_with_session(
            &[Criterion::JournalWorkGraphPatch {
                require_addition: true,
                require_active_revision: false,
                require_retired_revision: true,
                require_cancelled_revision: true,
                require_superseded_revision: false,
                require_dependency_change: false,
                require_atomic_retire_and_add: true,
            }],
            &outcome_with_tools(&[]),
            Some(&capture),
        );

        assert!(result[0].passed, "{}", result[0].detail);
    }

    #[test]
    fn journal_work_graph_patch_accepts_deferred_admission_mutation_at_settlement() {
        let capture = mk_session(&[(
            "turn",
            serde_json::json!({
                "tool_calls": [
                    {
                        "tool_call_id": "start",
                        "name": "start_work",
                        "ok": true,
                        "result": {
                            "status": "started",
                            "work_id": "work-1",
                            "graph_revision": 2,
                            "declared_tasks": [
                                {"item_id": "task-1", "item_revision": 1},
                                {"item_id": "task-2", "item_revision": 1}
                            ],
                            "task_board_update": {
                                "kind": "snapshot",
                                "graph_revision": 2,
                                "tasks": [
                                    {"item_id": "root", "item_revision": 1, "declaration_state": "active"},
                                    {"item_id": "task-1", "item_revision": 1, "declaration_state": "active"},
                                    {"item_id": "task-2", "item_revision": 1, "declaration_state": "active"}
                                ]
                            }
                        }
                    },
                    {
                        "tool_call_id": "settle-first",
                        "name": "settle_work_item",
                        "ok": true,
                        "result": {
                            "status": "recorded",
                            "outcome": "delivered",
                            "settlement_transition": {"item_id": "task-1", "delivery_status": "delivered"},
                            "next_task": {"item_id": "replacement-1"}
                        }
                    },
                    {
                        "tool_call_id": "inspect-after-settlement",
                        "name": "inspect_work_plan",
                        "ok": true,
                        "result": {
                            "basis": {"work_id": "work-1", "graph_revision": 3},
                            "items": {"entries": [
                                {"item_id": "root", "revision": 1, "declaration_state": "active"},
                                {"item_id": "task-1", "revision": 1, "declaration_state": "active"},
                                {"item_id": "task-2", "revision": 2, "declaration_state": "cancelled"},
                                {"item_id": "replacement-1", "revision": 1, "declaration_state": "active"}
                            ]}
                        }
                    }
                ]
            }),
        )]);
        let criterion = Criterion::JournalWorkGraphPatch {
            require_addition: true,
            require_active_revision: false,
            require_retired_revision: true,
            require_cancelled_revision: true,
            require_superseded_revision: false,
            require_dependency_change: false,
            require_atomic_retire_and_add: true,
        };
        let result = evaluate_deterministic_with_session(
            std::slice::from_ref(&criterion),
            &outcome_with_tools(&[]),
            Some(&capture),
        );
        assert!(result[0].passed, "{}", result[0].detail);

        let mut receipt_capture = capture.clone();
        let calls = receipt_capture.events[0].raw["tool_calls"]
            .as_array_mut()
            .unwrap();
        let inspected = calls.pop().unwrap();
        calls[1]["result"]["task_board_update"] = serde_json::json!({
            "kind": "upsert", "work_id": "work-1", "graph_revision": 3,
            "tasks": inspected["result"]["items"]["entries"]
        });
        let checked = evaluate_deterministic_with_session(
            std::slice::from_ref(&criterion),
            &outcome_with_tools(&[]),
            Some(&receipt_capture),
        );
        assert!(checked[0].passed, "{}", checked[0].detail);
        for (field, invalid) in [
            ("work_id", serde_json::json!("other-work")),
            ("graph_revision", serde_json::json!(2)),
        ] {
            let mut invalid_capture = receipt_capture.clone();
            invalid_capture.events[0].raw["tool_calls"][1]["result"]["task_board_update"][field] =
                invalid;
            let checked = evaluate_deterministic_with_session(
                std::slice::from_ref(&criterion),
                &outcome_with_tools(&[]),
                Some(&invalid_capture),
            );
            assert!(
                !checked[0].passed,
                "invalid settlement {field} must not prove mutation"
            );
        }

        let unrelated_work = mk_session(&[(
            "turn",
            serde_json::json!({
                "tool_calls": [
                    {
                        "tool_call_id": "start",
                        "name": "start_work",
                        "ok": true,
                        "result": {
                            "status": "started",
                            "work_id": "work-1",
                            "graph_revision": 2,
                            "declared_tasks": [
                                {"item_id": "task-1", "item_revision": 1},
                                {"item_id": "task-2", "item_revision": 1}
                            ]
                        }
                    },
                    {
                        "tool_call_id": "settle-first",
                        "name": "settle_work_item",
                        "ok": true,
                        "result": {
                            "status": "recorded",
                            "outcome": "delivered",
                            "settlement_transition": {"item_id": "task-1", "delivery_status": "delivered"},
                            "next_task": {"item_id": "replacement-1"}
                        }
                    },
                    {
                        "tool_call_id": "inspect-other-work",
                        "name": "inspect_work_plan",
                        "ok": true,
                        "result": {
                            "basis": {"work_id": "work-2", "graph_revision": 3},
                            "items": {"entries": [
                                {"item_id": "task-2", "revision": 2, "declaration_state": "cancelled"},
                                {"item_id": "replacement-1", "revision": 1, "declaration_state": "active"}
                            ]}
                        }
                    }
                ]
            }),
        )]);
        let rejected = evaluate_deterministic_with_session(
            &[criterion],
            &outcome_with_tools(&[]),
            Some(&unrelated_work),
        );
        assert!(!rejected[0].passed, "{}", rejected[0].detail);
        assert!(rejected[0].detail.contains("addition"));
        assert!(rejected[0].detail.contains("cancelled revision"));
    }

    #[test]
    fn journal_work_graph_patch_can_match_collective_mutation_sequence() {
        let capture = mk_session(&[(
            "turn",
            serde_json::json!({
                "tool_calls": [
                    {
                        "tool_call_id": "start",
                        "name": "start_work",
                        "ok": true,
                        "result": {"status": "started"}
                    },
                    {
                        "tool_call_id": "invalid-combined-attempt",
                        "name": "propose_work_plan",
                        "ok": false,
                        "args": {
                            "additions": [{"item_id": "obsolete"}],
                            "revisions": [
                                {"item_id": "obsolete", "declaration_state": "superseded"}
                            ],
                            "dependencies": [],
                            "dependency_removals": []
                        },
                        "result": {"status": "error"}
                    },
                    {
                        "tool_call_id": "retire",
                        "name": "propose_work_plan",
                        "ok": true,
                        "args": {
                            "additions": [],
                            "revisions": [
                                {"item_id": "obsolete", "declaration_state": "superseded"}
                            ],
                            "dependencies": [],
                            "dependency_removals": []
                        },
                        "result": {"status": "accepted", "result_graph_revision": 2}
                    },
                    {
                        "tool_call_id": "replace",
                        "name": "propose_work_plan",
                        "ok": true,
                        "args": {
                            "additions": [{"item_id": "replacement"}],
                            "revisions": [],
                            "dependencies": [],
                            "dependency_removals": []
                        },
                        "result": {"status": "accepted", "result_graph_revision": 3}
                    }
                ]
            }),
        )]);
        let result = evaluate_deterministic_with_session(
            &[Criterion::JournalWorkGraphPatch {
                require_addition: true,
                require_active_revision: false,
                require_retired_revision: true,
                require_cancelled_revision: false,
                require_superseded_revision: false,
                require_dependency_change: false,
                require_atomic_retire_and_add: false,
            }],
            &outcome_with_tools(&[]),
            Some(&capture),
        );
        assert!(result[0].passed, "{}", result[0].detail);
        assert!(
            result[0]
                .detail
                .contains("2 durable Work graph mutation evidence"),
            "{}",
            result[0].detail
        );

        let atomic = evaluate_deterministic_with_session(
            &[Criterion::JournalWorkGraphPatch {
                require_addition: true,
                require_active_revision: false,
                require_retired_revision: true,
                require_cancelled_revision: false,
                require_superseded_revision: false,
                require_dependency_change: false,
                require_atomic_retire_and_add: true,
            }],
            &outcome_with_tools(&[]),
            Some(&capture),
        );
        assert!(!atomic[0].passed, "split proposals are not atomic");
        assert!(atomic[0].detail.contains("atomic retire-and-add"));
    }

    #[test]
    fn journal_work_graph_patch_keeps_exact_retirement_state_atomic() {
        let capture = mk_session(&[(
            "turn",
            serde_json::json!({
                "tool_calls": [
                    {
                        "tool_call_id": "start",
                        "name": "start_work",
                        "ok": true,
                        "result": {"status": "started"}
                    },
                    {
                        "tool_call_id": "cancel-separately",
                        "name": "propose_work_plan",
                        "ok": true,
                        "args": {
                            "additions": [],
                            "revisions": [
                                {"item_id": "cancelled", "declaration_state": "cancelled"}
                            ],
                            "dependencies": [],
                            "dependency_removals": []
                        },
                        "result": {"status": "accepted", "result_graph_revision": 2}
                    },
                    {
                        "tool_call_id": "add-with-different-retirement",
                        "name": "propose_work_plan",
                        "ok": true,
                        "args": {
                            "additions": [{"item_id": "fresh"}],
                            "revisions": [
                                {"item_id": "superseded", "declaration_state": "superseded"}
                            ],
                            "dependencies": [],
                            "dependency_removals": []
                        },
                        "result": {"status": "accepted", "result_graph_revision": 3}
                    }
                ]
            }),
        )]);

        let result = evaluate_deterministic_with_session(
            &[Criterion::JournalWorkGraphPatch {
                require_addition: true,
                require_active_revision: false,
                require_retired_revision: true,
                require_cancelled_revision: true,
                require_superseded_revision: false,
                require_dependency_change: false,
                require_atomic_retire_and_add: true,
            }],
            &outcome_with_tools(&[]),
            Some(&capture),
        );

        assert!(
            !result[0].passed,
            "cancellation must be atomic with addition"
        );
        assert!(result[0].detail.contains("atomic retire-and-add"));
    }

    #[test]
    fn journal_work_graph_patch_treats_supersession_as_a_retired_revision() {
        let capture = mk_session(&[(
            "turn",
            serde_json::json!({
                "tool_calls": [
                    {
                        "tool_call_id": "start",
                        "name": "start_work",
                        "ok": true,
                        "result": {"status": "started"}
                    },
                    {
                        "tool_call_id": "replan",
                        "name": "propose_work_plan",
                        "ok": true,
                        "args": {
                            "additions": [],
                            "revisions": [
                                {"item_id": "narrowed", "declaration_state": "superseded"}
                            ],
                            "dependencies": [],
                            "dependency_removals": []
                        },
                        "result": {"status": "accepted", "result_graph_revision": 2}
                    }
                ]
            }),
        )]);
        let outcome = outcome_with_tools(&[]);
        let results = evaluate_deterministic_with_session(
            &[Criterion::JournalWorkGraphPatch {
                require_addition: false,
                require_active_revision: false,
                require_retired_revision: true,
                require_cancelled_revision: false,
                require_superseded_revision: true,
                require_dependency_change: false,
                require_atomic_retire_and_add: false,
            }],
            &outcome,
            Some(&capture),
        );
        assert!(results[0].passed, "{}", results[0].detail);

        let cancellation = evaluate_deterministic_with_session(
            &[Criterion::JournalWorkGraphPatch {
                require_addition: false,
                require_active_revision: false,
                require_retired_revision: false,
                require_cancelled_revision: true,
                require_superseded_revision: false,
                require_dependency_change: false,
                require_atomic_retire_and_add: false,
            }],
            &outcome,
            Some(&capture),
        );
        assert!(
            !cancellation[0].passed,
            "supersession must not satisfy exact cancellation: {}",
            cancellation[0].detail
        );
    }

    #[test]
    fn journal_work_graph_patch_rejects_empty_requirement() {
        let error = validate_criterion(&Criterion::JournalWorkGraphPatch {
            require_addition: false,
            require_active_revision: false,
            require_retired_revision: false,
            require_cancelled_revision: false,
            require_superseded_revision: false,
            require_dependency_change: false,
            require_atomic_retire_and_add: false,
        })
        .expect_err("an unconstrained graph patch assertion would prove nothing");
        assert!(error.contains("at least one mutation dimension"));
    }

    #[test]
    fn turn_rounds_between_passes() {
        let mut out = RunOutcome::new("m");
        out.turn_rounds = 2;
        let r = evaluate_deterministic(&[Criterion::TurnRoundsBetween { min: 1, max: 3 }], &out);
        assert!(r[0].passed, "{}", r[0].detail);
    }

    #[test]
    fn turn_rounds_between_fails_too_many() {
        let mut out = RunOutcome::new("m");
        out.turn_rounds = 10;
        let r = evaluate_deterministic(&[Criterion::TurnRoundsBetween { min: 1, max: 3 }], &out);
        assert!(!r[0].passed);
        assert!(r[0].detail.contains("10"));
    }

    #[test]
    fn cache_rate_above_passes() {
        let mut out = RunOutcome::new("m");
        out.total_tool_calls = 10;
        out.cache_hits = 8;
        let r = evaluate_deterministic(
            &[Criterion::CacheRateAbove {
                threshold: 0.5,
                min_calls: 1,
            }],
            &out,
        );
        assert!(r[0].passed, "{}", r[0].detail);
    }

    #[test]
    fn cache_rate_above_fails() {
        let mut out = RunOutcome::new("m");
        out.total_tool_calls = 10;
        out.cache_hits = 1;
        let r = evaluate_deterministic(
            &[Criterion::CacheRateAbove {
                threshold: 0.5,
                min_calls: 1,
            }],
            &out,
        );
        assert!(!r[0].passed);
        assert!(r[0].detail.contains("10.0%"));
    }

    #[test]
    fn cache_rate_above_fails_when_no_tools_and_min_calls_set() {
        let out = RunOutcome::new("m");
        let r = evaluate_deterministic(
            &[Criterion::CacheRateAbove {
                threshold: 0.9,
                min_calls: 1,
            }],
            &out,
        );
        assert!(!r[0].passed, "min_calls=1 with 0 tool calls must FAIL");
        assert!(r[0].detail.contains("too few tool calls"));
    }

    #[test]
    fn cache_rate_above_skip_passes_no_tools_when_min_calls_zero() {
        let out = RunOutcome::new("m");
        let r = evaluate_deterministic(
            &[Criterion::CacheRateAbove {
                threshold: 0.9,
                min_calls: 0,
            }],
            &out,
        );
        assert!(r[0].passed, "min_calls=0 with no tools should skip-pass");
    }

    #[test]
    fn cache_rate_above_fails_when_step_events_missing() {
        let mut out = RunOutcome::new("m");
        out.tool_calls_count = 3; // envelope says tools were called
        out.total_tool_calls = 0; // but step_events weren't parsed
        let r = evaluate_deterministic(
            &[Criterion::CacheRateAbove {
                threshold: 0.5,
                min_calls: 1,
            }],
            &out,
        );
        assert!(!r[0].passed);
        assert!(r[0].detail.contains("step_events missing"));
    }

    use crate::exec::test_support::{cache_outcome, cache_request_outcome};

    fn cache_ratio(
        executions: &[&RunOutcome],
        min: f64,
        warmup_turns: u32,
        warmup_rounds: u32,
    ) -> CriterionResult {
        let criterion = Criterion::ProviderPromptCacheReadRatio {
            min,
            warmup_turns,
            warmup_rounds,
        };
        evaluate_with_primary_executions(
            &[criterion],
            &RunOutcome::new("aggregate"),
            None,
            executions,
        )
        .remove(0)
    }

    #[test]
    fn prompt_cache_tokens_uses_every_physical_execution_once() {
        let criterion = Criterion::AllOf {
            criteria: vec![Criterion::PromptCacheTokens {
                min_read: 30,
                min_creation: 3,
                max_creation: Some(3),
            }],
        };
        let root = cache_outcome("root", 10, 1);
        let step = cache_outcome("step", 20, 2);
        let mut aggregate = RunOutcome::new("m");
        aggregate.cached_input_tokens = 999_999;
        let evaluate = |executions: &[&RunOutcome]| {
            evaluate_with_primary_executions(
                std::slice::from_ref(&criterion),
                &aggregate,
                None,
                executions,
            )
            .remove(0)
        };
        assert!(evaluate(&[&root, &step]).passed);
        assert!(!evaluate(&[&root]).passed);
        for executions in [vec![&root, &root], vec![&root, &aggregate], vec![]] {
            let result = evaluate(&executions);
            assert!(!result.passed);
            assert!(result.detail.contains("evidence unavailable"));
        }
        let mut incomplete = step.clone();
        let usage = incomplete
            .explain_capture
            .as_mut()
            .unwrap()
            .events
            .iter_mut()
            .find_map(|fact| fact.usage.as_mut())
            .unwrap();
        usage.basis = astra_turn_types::ExplainAnalyzeUsageBasisV1::ProviderPartial;
        usage.cache_creation_tokens = None;
        usage.measured_input_tokens = Some(122);
        let partial = evaluate(&[&root, &incomplete]);
        assert!(!partial.passed);
        assert!(partial.detail.contains("cache read=30"), "{partial:?}");
        assert!(partial.detail.contains("creation bounds unavailable"));
        let mut foreign = step.clone();
        foreign.run_id = Some("different".into());
        assert!(!evaluate(&[&root, &foreign]).passed);
        let huge = cache_outcome("huge", u64::MAX - 100, 0);
        let result = evaluate(&[&root, &huge]);
        assert!(!result.passed && result.detail.contains("evidence unavailable"));
    }

    #[test]
    fn prompt_cache_tokens_negative_witness_cannot_borrow_followup_usage() {
        let root = cache_outcome("root", 10, 1)
            .with_exit_code(1)
            .with_final_state("interrupted")
            .with_interruption_kind("model_error");
        let step = cache_outcome("step", 20, 2);
        let criteria = [Criterion::AllOf {
            criteria: vec![
                Criterion::ExitCode { code: 1 },
                Criterion::PromptCacheTokens {
                    min_read: 30,
                    min_creation: 3,
                    max_creation: Some(3),
                },
            ],
        }];
        assert!(
            evaluate_with_primary_executions(&criteria, &root, None, &[&root, &step])[0].passed
        );
        assert!(!accepts_negative_terminal(&criteria, &root, None));
        let alternatives = [Criterion::AnyOf {
            criteria: vec![criteria[0].clone(), Criterion::ExitCode { code: 1 }],
        }];
        assert!(accepts_negative_terminal(&alternatives, &root, None));
        assert!(!accepts_negative_terminal(
            &alternatives,
            &root.clone().with_interruption_kind("timeout"),
            None
        ));
        assert!(!accepts_negative_terminal(
            &alternatives,
            &root.with_exit_code(-1),
            None
        ));
    }

    #[test]
    fn prompt_cache_tokens_requires_read_and_creation_buckets() {
        let c = Criterion::PromptCacheTokens {
            min_read: 10,
            min_creation: 5,
            max_creation: None,
        };
        let mut out = cache_outcome("r", 12, 5);
        let r = evaluate_one(&c, &out, None);
        assert!(r.passed, "{r:?}");

        out = cache_outcome("r", 9, 5);
        let r = evaluate_one(&c, &out, None);
        assert!(!r.passed, "{r:?}");
    }

    /// `max_creation` flags excessive cache-rebuild. Catches the failure mode
    /// where cache_read is healthy but cache_creation is also huge — i.e. the
    /// prefix is hitting partially but something after the marker is forcing
    /// re-creation every turn (silent 40-60% hit-rate regressions).
    #[test]
    fn prompt_cache_tokens_max_creation_catches_churn() {
        let c = Criterion::PromptCacheTokens {
            min_read: 10000,
            min_creation: 0,
            max_creation: Some(15_000),
        };
        // Healthy: read well past min, creation within ceiling.
        let mut out = cache_outcome("r", 30_000, 4_000);
        let r = evaluate_one(&c, &out, None);
        assert!(r.passed, "healthy cache should pass: {r:?}");

        // Regression: plenty of reads, but creation explodes — partial cache hit.
        out = cache_outcome("r", 30_000, 25_000);
        let r = evaluate_one(&c, &out, None);
        assert!(
            !r.passed,
            "max_creation must fire when cache creation exceeds the ceiling: {r:?}"
        );
        assert!(
            r.detail.contains("25000") && r.detail.contains("15000"),
            "detail must surface both observed and ceiling: {}",
            r.detail
        );
    }

    #[test]
    fn prompt_cache_tokens_max_creation_defaults_to_unbounded() {
        // An omitted ceiling is deliberately unbounded.
        let c = Criterion::PromptCacheTokens {
            min_read: 10,
            min_creation: 0,
            max_creation: None,
        };
        let out = cache_outcome("r", 100, 999_999);
        let r = evaluate_one(&c, &out, None);
        assert!(
            r.passed,
            "unlimited creation must pass when max_creation is None: {r:?}"
        );
    }

    #[test]
    fn prompt_cache_tokens_validation_catches_inverted_bounds() {
        // min_creation > max_creation is unreachable — validation must reject
        // it so YAML authors notice typos at parse time, not run time.
        let c = Criterion::PromptCacheTokens {
            min_read: 100,
            min_creation: 5_000,
            max_creation: Some(1_000),
        };
        let err = validate_criterion(&c).unwrap_err();
        assert!(
            err.contains("max_creation"),
            "validate must mention the offending field: {err}"
        );
    }

    #[test]
    fn provider_prompt_cache_read_ratio_rejects_invalid_min() {
        for min in [-0.01, 1.01, f64::NAN, f64::INFINITY] {
            let criterion = Criterion::ProviderPromptCacheReadRatio {
                min,
                warmup_turns: 1,
                warmup_rounds: 0,
            };
            let error = validate_criterion(&criterion).expect_err("invalid ratio must fail");
            assert!(error.contains("finite in [0.0, 1.0]"), "{error}");
        }
    }

    #[test]
    fn stable_prefix_coverage_rejects_invalid_bounds() {
        for min in [-0.01, 1.01, f64::NAN, f64::INFINITY] {
            let criterion = Criterion::ProviderStablePrefixCacheCoverage {
                min,
                min_observations: 1,
            };
            let error = validate_criterion(&criterion).expect_err("invalid ratio must fail");
            assert!(error.contains("finite in [0.0, 1.0]"), "{error}");
        }
        let criterion = Criterion::ProviderStablePrefixCacheCoverage {
            min: 0.95,
            min_observations: 0,
        };
        let error = validate_criterion(&criterion).expect_err("zero observations must fail");
        assert!(error.contains("min_observations must be >= 1"), "{error}");
    }
}
