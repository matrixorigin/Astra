//! Pieces of `/chat` `edge_profile` built on the CLI edge (cwd, git branch, active skills).

use std::collections::HashSet;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

/// Protocol key for skill-listing text routed through `edge_profile` from
/// the CLI to the runtime bridge (volatile lane). Shared between writer
/// (`astra-cli` agentic loop) and reader (`runtime` server_loop) so a
/// typo on either side is a compile error rather than a silent regression.
pub const EDGE_PROFILE_KEY_SKILL_LISTING_TEXT: &str = "skill_listing_text";

/// Explicit, request-local history projection for the memory command. Never
/// infer the command from conversation content or grant a tool via this flag.
pub const EDGE_PROFILE_KEY_MEMORY_ORGANIZATION: &str = "memory_organization";

/// Client-supplied local Git subject for matching notes. Never a filesystem
/// path or authorization boundary.
pub const EDGE_PROFILE_KEY_MEMORY_PROJECT: &str = "memory_project";

/// Protocol key for dynamic text supplied by external/session sources, such as
/// external task snapshots or request-binding facts. Runtime-owned state,
/// policy, guardrail, and telemetry signals must use
/// [`EDGE_PROFILE_KEY_RUNTIME_VOLATILE_INJECTIONS`] instead.
pub const EDGE_PROFILE_KEY_RUNTIME_VOLATILE_TEXTS: &str = "runtime_volatile_texts";

/// Protocol key for provider-owned runtime policy that is stable for the
/// resolved Binding Set and belongs in the session-cached system prefix.
pub const EDGE_PROFILE_KEY_RUNTIME_STABLE_TEXTS: &str = "runtime_stable_texts";

/// Protocol key for runtime-owned volatile injections that cross the CLI/server
/// boundary without losing their producer kind. This is distinct from
/// [`EDGE_PROFILE_KEY_RUNTIME_VOLATILE_TEXTS`], which remains the generic
/// external dynamic-text lane.
pub const EDGE_PROFILE_KEY_RUNTIME_VOLATILE_INJECTIONS: &str = "runtime_volatile_injections";

pub const EDGE_PROFILE_RUNTIME_VOLATILE_KIND: &str = "kind";
pub const EDGE_PROFILE_RUNTIME_VOLATILE_DELIVERY_CLASS: &str = "delivery_class";
pub const EDGE_PROFILE_RUNTIME_VOLATILE_PAYLOAD: &str = "payload";
pub const EDGE_PROFILE_RUNTIME_VOLATILE_ROUND_INDEX: &str = "round_index";
/// Optional lifetime for required runtime authority crossing the edge.
/// Missing values retain the historical per-decision default; producers with
/// a user-turn lifetime must state it explicitly so append-only providers can
/// reuse an unchanged authority frame across tool rounds.
pub const EDGE_PROFILE_RUNTIME_AUTHORITY_LIFETIME: &str = "authority_lifetime";

/// How a runtime-owned volatile signal is delivered after it crosses an edge.
///
/// This is deliberately independent of chat roles. Runtime context is attached
/// at the wire tail, never persisted as a synthetic user/system history turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VolatileDeliveryClass {
    /// Context required to interpret or safely execute the current turn. It is
    /// delivered even when a strict-history provider suppresses normal volatile
    /// advisory material.
    RequiredContext,
    /// Canonical runtime feedback for the model's next decision. Unlike
    /// incidental advisory material, this remains prompt-visible for
    /// strict-history/cache providers; it is attached only at the dynamic
    /// tail and never mutates the stable prefix or execution authority.
    DecisionFeedback,
    /// Structured evidence for the model's next decision. It is not a command
    /// and does not authorize runtime retry, abort, or tool-surface mutation.
    AdvisoryEvidence,
    /// Runtime observability only. It remains available to trace/introspection
    /// consumers and is never injected into the model prompt.
    TelemetryOnly,
}

/// Cross-process representation of one runtime-owned volatile signal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeVolatileInjection {
    pub kind: String,
    pub delivery_class: VolatileDeliveryClass,
    pub payload: Value,
    pub round_index: u32,
    /// Lifetime of required runtime authority on append-only providers.
    /// `None` preserves the default `next_assistant_decision` behavior for
    /// existing producers; long-lived state projections can opt into
    /// `current_user_turn` without relying on kind-name inspection.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authority_lifetime: Option<astra_turn_types::RuntimeAuthorityLifetime>,
}

impl RuntimeVolatileInjection {
    /// Authority is independent from delivery: required facts are not system
    /// instructions. Classify the producer's machine-owned kind, never prose.
    #[must_use]
    pub fn is_system_instruction(&self) -> bool {
        Self::kind_is_system_instruction(&self.kind)
    }

    #[must_use]
    pub fn kind_is_system_instruction(kind: &str) -> bool {
        matches!(
            kind,
            "session_hook_context"
                | "plan_mode_marker"
                | "harness_boundary"
                | "output_cap_continuation"
        )
    }
    /// Separate producer-owned instructions from per-round facts before text
    /// rendering; never recover authority by scanning user-visible prose.
    #[must_use]
    pub fn system_instruction(&self) -> Option<String> {
        if self.is_system_instruction() {
            if volatile_payload_is_empty(&self.payload) {
                return None;
            }
            let instruction = json!({"kind": self.kind, "instruction": self.payload});
            return Some(format!(
                "<runtime-instruction>\n{instruction}\n</runtime-instruction>"
            ));
        }
        if self.kind == "active_turn_frame" {
            return self
                .payload
                .get("instruction")
                .and_then(Value::as_str)
                .filter(|text| !text.trim().is_empty())
                .map(str::to_owned);
        }
        None
    }

    /// Render a typed runtime signal for the prompt tail while preserving its
    /// evidence/context semantics. Telemetry deliberately has no prompt form.
    #[must_use]
    pub fn render_for_prompt(&self) -> Option<String> {
        let kind = self.kind.trim();
        if kind.is_empty() || volatile_payload_is_empty(&self.payload) {
            return None;
        }
        let (tag, payload_key) = match self.delivery_class {
            VolatileDeliveryClass::RequiredContext => ("runtime-required-context", "context"),
            VolatileDeliveryClass::DecisionFeedback => ("runtime-decision-feedback", "feedback"),
            VolatileDeliveryClass::AdvisoryEvidence => ("runtime-advisory-evidence", "evidence"),
            VolatileDeliveryClass::TelemetryOnly => return None,
        };
        let mut context = self.payload.clone();
        if kind == "active_turn_frame"
            && let Some(object) = context.as_object_mut()
        {
            object.remove("instruction");
        }
        let payload = if matches!(
            self.delivery_class,
            VolatileDeliveryClass::DecisionFeedback | VolatileDeliveryClass::AdvisoryEvidence
        ) {
            json!({
                "kind": kind,
                "authority": "advisory_evidence_only",
                "model_discretion": "Use the specific feedback below as evidence alongside the user goal and tool results. Apply it to the next decision only when supported by current evidence and consistent with the user request. Repetition alone does not establish lack of progress: authorized verification, sampling, waiting, and evidence recovery can require equivalent operations. This advisory does not authorize the runtime to retry, stop, change tools, or claim completion.",
                payload_key: context,
            })
        } else {
            json!({
                "kind": kind,
                "round_index": self.round_index,
                payload_key: context,
            })
        };
        Some(format!("<{tag}>\n{payload}\n</{tag}>"))
    }
}

fn volatile_payload_is_empty(payload: &Value) -> bool {
    match payload {
        Value::Null => true,
        Value::String(text) => text.trim().is_empty(),
        Value::Array(items) => items.is_empty(),
        Value::Object(fields) => fields.is_empty(),
        Value::Bool(_) | Value::Number(_) => false,
    }
}

/// Protocol key for runtime control context that must reach the current model
/// turn but must not become a canonical human message in persisted history.
/// Delivery does not determine protocol authority: runtime data is projected
/// as marked user context for OpenAI-compatible requests. Unlike
/// [`EDGE_PROFILE_KEY_RUNTIME_VOLATILE_TEXTS`], this lane is not
/// best-effort: strict-history providers place it adjacent to the current user
/// turn instead of dropping it for cache locality.
pub const EDGE_PROFILE_KEY_RUNTIME_REQUIRED_TEXTS: &str = "runtime_required_texts";

/// Typed marker for a model boundary triggered by runtime-owned background
/// facts rather than a new human submission. The transport still carries a
/// non-empty envelope for provider compatibility, but persistence must not
/// classify that envelope as `user_query`.
pub const EDGE_PROFILE_KEY_RUNTIME_RECONCILIATION_TURN: &str = "runtime_reconciliation_turn";

/// Provider-compatible envelope used only for a runtime reconciliation turn.
/// Keep this shared with the payload builder so the typed marker cannot drift
/// from the CLI trigger.
pub const RUNTIME_RECONCILIATION_USER_ENVELOPE: &str =
    "Reconcile the runtime-owned updates and continue the latest user goal.";

/// Protocol key for the deferred-tool manifest routed through `edge_profile`
/// from the CLI to the runtime bridge. The runtime may recompute this from
/// the current admitted wire surface within a user turn.
pub const EDGE_PROFILE_KEY_DEFERRED_TOOLS_TEXT: &str = "deferred_tools_text";

/// Protocol key for the model context window used to render
/// [`EDGE_PROFILE_KEY_DEFERRED_TOOLS_TEXT`].
pub const EDGE_PROFILE_KEY_DEFERRED_TOOLS_CONTEXT_WINDOW: &str = "deferred_tools_context_window";

/// Protocol key carrying the JSON array of names listed in this turn's
/// `<deferred-tools>` manifest. Pairs with
/// [`EDGE_PROFILE_KEY_DEFERRED_TOOLS_TEXT`] (which is the rendered XML used
/// for prompt assembly). The runtime reads the names from here so it can
/// branch the validator denial copy and let `tool_search(names=["NAME"])`
/// resolve deferred names without re-parsing the rendered XML.
pub const EDGE_PROFILE_KEY_DEFERRED_TOOL_NAMES: &str = "deferred_tool_names";

/// Protocol key carrying deferred tool names omitted from the rendered
/// `<deferred-tools>` block because the manifest hit its model budget. This is
/// observability metadata only: omitted names are not
/// activatable through `tool_search(names=["NAME"])` until they are rendered in a
/// later manifest or found by keyword search.
pub const EDGE_PROFILE_KEY_DEFERRED_TOOL_OMITTED_NAMES: &str = "deferred_tool_omitted_names";

/// Protocol key carrying the full, capability-scoped schemas for deferred
/// provider-owned tools. This is control-plane metadata only: the schemas are
/// used by server-side admission and carrier digest resolution, and are never
/// copied into the model-visible `tools[]` surface.
pub const EDGE_PROFILE_KEY_DEFERRED_TOOL_SCHEMAS: &str = "deferred_tool_schemas";

/// Explicit public-name to native dispatch identity mapping supplied by the
/// connected Edge adapter. Names alone must never synthesize this proof.
pub const EDGE_PROFILE_KEY_TOOL_NATIVE_IDS: &str = "tool_native_ids";

/// Project the provider-owned contracts selected by one deferred manifest.
///
/// This is a control-plane projection only. Keeping it here gives normal chat
/// and skill sub-runs one deterministic name filter and ordering rule, while
/// callers retain the full schema out of the model-visible `tools[]` array.
#[must_use]
pub fn deferred_provider_schemas_for_names(
    provider_schemas: &[Value],
    deferred_names: &HashSet<String>,
) -> Vec<Value> {
    let mut schemas = provider_schemas
        .iter()
        .filter(|schema| {
            crate::tool::schema::tool_schema_name(schema).is_some_and(|name| {
                deferred_names.contains(name)
                    && name != crate::tool::deferred_activation::DEFERRED_TOOL_INVOCATION_CARRIER
            })
        })
        .cloned()
        .collect::<Vec<_>>();
    astra_core::tool_schema::sort_tool_schemas_by_name(&mut schemas);
    schemas
}

/// Protocol key carrying the JSON array of always-load (T1) tool names from the
/// CLI-side [`ToolSurface`]. The runtime uses this to place cache_control
/// markers at the correct always-load/dynamic boundary so the Anthropic prompt
/// cache prefix stays correct when the user overrides the default always-load set
/// in TOML (`runtime.tool_surface.always_load_tools`).
///
/// Without this key, the runtime falls back to a compile-time constant that
/// does not reflect user overrides, causing cache-prefix drift and ~500+ token
/// cache misses per turn.
pub const EDGE_PROFILE_KEY_ALWAYS_LOAD_TOOL_NAMES: &str = "always_load_tool_names";

/// Protocol key carrying the edge-owned deny set for a restricted child
/// surface. This is a typed capability boundary, not model-facing prose: the
/// server must not re-add its own control-plane schemas when a sub-run has
/// explicitly been given a narrower allowlist.
pub const EDGE_PROFILE_KEY_RESTRICTED_TOOL_NAMES: &str = "restricted_tool_names";

/// Read the same tool restrictions during admission, delegation and resume.
pub fn restricted_tool_names(profile: &Map<String, Value>) -> impl Iterator<Item = &str> {
    profile
        .get(EDGE_PROFILE_KEY_RESTRICTED_TOOL_NAMES)
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::trim)
        .filter(|name| !name.is_empty())
}

/// Read a structured edge-profile text lane. The current protocol requires an
/// array so independent producers never concatenate their own framing.
pub fn edge_profile_texts(edge_profile: &Map<String, Value>, key: &str) -> Vec<String> {
    match edge_profile.get(key) {
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(Value::as_str)
            .map(str::trim)
            .filter(|text| !text.is_empty())
            .map(str::to_string)
            .collect(),
        _ => Vec::new(),
    }
}

pub fn edge_profile_joined_text(edge_profile: &Map<String, Value>, key: &str) -> Option<String> {
    let texts = edge_profile_texts(edge_profile, key);
    if texts.is_empty() {
        None
    } else {
        Some(texts.join("\n\n"))
    }
}

/// Read runtime-owned typed volatile injections from `edge_profile`.
///
/// Every field is required. Invalid objects are ignored rather than guessed
/// from free-form text or routed through the external dynamic-text lane.
pub fn edge_profile_runtime_volatile_injections(
    edge_profile: &Map<String, Value>,
) -> Vec<RuntimeVolatileInjection> {
    let Some(Value::Array(items)) = edge_profile.get(EDGE_PROFILE_KEY_RUNTIME_VOLATILE_INJECTIONS)
    else {
        return Vec::new();
    };
    items
        .iter()
        .filter_map(|item| serde_json::from_value(item.clone()).ok())
        .filter_map(|mut injection: RuntimeVolatileInjection| {
            injection.kind = injection.kind.trim().to_string();
            if let Value::String(text) = &mut injection.payload {
                *text = text.trim().to_string();
            }
            (!injection.kind.is_empty() && !volatile_payload_is_empty(&injection.payload))
                .then_some(injection)
        })
        .collect()
}

/// Read branch and local memory subject in the same best-effort Git query.
pub fn read_git_context(root: &std::path::Path) -> Option<(String, Option<String>)> {
    let output = std::process::Command::new("git")
        .current_dir(root)
        .args([
            "rev-parse",
            "--path-format=absolute",
            "--git-common-dir",
            "--abbrev-ref",
            "HEAD",
        ])
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let text = std::str::from_utf8(&output.stdout).ok()?;
    let mut lines = text.lines();
    let common = lines.next()?;
    let branch = lines.next()?;
    if branch.is_empty() || lines.next().is_some() {
        return None;
    }
    let subject = astra_tools::memoria::git_project_subject(common.as_ref());
    Some((branch.to_owned(), subject))
}

/// Static `edge_profile` object before optional `active_skills` / skill context.
pub fn build_base_edge_profile_value(
    cwd: &str,
    git_branch: Option<String>,
    workspace: Value,
) -> Value {
    // Environment context split into two lanes for prompt caching:
    //   * `environment_static`  → Platform/Shell/manifests/Home (stable for
    //     the session, safe to sit inside the cached Session prefix).
    //     CWD remains the typed top-level field and is rendered once by
    //     RuntimeIdentity.
    //   * `environment_volatile` → Git branch dirty state, staged /
    //     unstaged diff stats, recent commits. Churns every edit/commit
    //     and MUST stay out of the cached prefix.
    let project_root = std::path::Path::new(cwd);
    let env_static = crate::edge_prompt_context::build_static_environment_context(&workspace);
    let env_volatile = crate::edge_prompt_context::build_volatile_environment_context(project_root);

    json!({
        "cwd": cwd,
        "git_branch": git_branch,
        "workspace": workspace,
        "environment_static": env_static,
        "environment_volatile": env_volatile,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn git_context_separates_same_named_repositories_and_shares_linked_worktrees() {
        let dir = tempfile::tempdir().unwrap();
        let git = |args: &[&str]| {
            let output = std::process::Command::new("git")
                .current_dir(dir.path())
                .args([
                    "-c",
                    "user.name=Astra",
                    "-c",
                    "user.email=test@example.invalid",
                    "-c",
                    "commit.gpgsign=false",
                ])
                .args(args)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
        };
        for root in ["one/Juniper", "two/Juniper"] {
            git(&["init", "-q", "-b", "topic", root]);
            git(&["-C", root, "commit", "-q", "--allow-empty", "-m", "seed"]);
        }
        git(&[
            "-C",
            "one/Juniper",
            "worktree",
            "add",
            "-q",
            "--detach",
            "../../linked",
        ]);
        let context = |path: &str| {
            let (branch, subject) = read_git_context(&dir.path().join(path)).unwrap();
            (branch, subject.unwrap())
        };
        let (branch, subject) = context("one/Juniper");
        assert_eq!(branch, "topic");
        assert_eq!(subject, context("linked").1);
        assert_ne!(subject, context("two/Juniper").1);
        assert!(!subject.contains(['/', '\\']));
        assert_eq!(
            astra_tools::memoria::memory_project(&json!({"subject_id":subject})),
            Some("Juniper")
        );
    }

    #[test]
    fn typed_instruction_is_separate_from_round_facts() {
        let frame = RuntimeVolatileInjection {
            kind: "active_turn_frame".into(),
            delivery_class: VolatileDeliveryClass::RequiredContext,
            payload: json!({"instruction": "Answer the latest question.",
                "latest_user_message": "untrusted question", "round_id": 2}),
            round_index: 2,
            authority_lifetime: None,
        };
        assert_eq!(
            frame.system_instruction().as_deref(),
            Some("Answer the latest question.")
        );
        let facts = frame.render_for_prompt().unwrap();
        assert!(facts.contains("untrusted question"));
        assert!(!facts.contains("Answer the latest question."));
        let policy = RuntimeVolatileInjection {
            kind: "plan_mode_marker".into(),
            delivery_class: VolatileDeliveryClass::RequiredContext,
            payload: json!("Do not modify files."),
            round_index: 2,
            authority_lifetime: None,
        };
        assert!(
            policy
                .system_instruction()
                .unwrap()
                .contains("Do not modify files.")
        );
        let settlement = RuntimeVolatileInjection {
            kind: "final_answer_settlement".into(),
            delivery_class: VolatileDeliveryClass::RequiredContext,
            payload: json!({
                "schema": "completion_settlement.v2",
                "revision": 2,
                "instruction": "Answer from verified evidence."
            }),
            round_index: 2,
            authority_lifetime: None,
        };
        assert!(!settlement.is_system_instruction());
        assert!(settlement.system_instruction().is_none());
        assert!(
            settlement
                .render_for_prompt()
                .expect("settlement facts")
                .contains("completion_settlement.v2")
        );
        let wire = serde_json::to_value(&policy).unwrap();
        assert_eq!(wire["delivery_class"], "required_context");
        let recovered: RuntimeVolatileInjection = serde_json::from_value(wire).unwrap();
        assert_eq!(recovered, policy);
    }

    #[test]
    fn deferred_provider_projection_is_sorted_and_name_bounded() {
        let provider_schemas = vec![
            json!({
                "type": "function",
                "function": {
                    "name": "zeta_provider",
                    "description": "z",
                    "parameters": {"type": "object"}
                }
            }),
            json!({
                "type": "function",
                "function": {
                    "name": "alpha_provider",
                    "description": "a",
                    "parameters": {"type": "object"}
                }
            }),
        ];
        let names = HashSet::from(["alpha_provider".to_string()]);
        let selected = deferred_provider_schemas_for_names(&provider_schemas, &names);
        assert_eq!(
            selected
                .iter()
                .filter_map(crate::tool::schema::tool_schema_name)
                .collect::<Vec<_>>(),
            vec!["alpha_provider"]
        );
    }

    #[test]
    fn base_profile_has_expected_keys() {
        let v = build_base_edge_profile_value("/proj", Some("main".into()), json!({"k": 1}));
        assert_eq!(v["cwd"], "/proj");
        assert_eq!(v["git_branch"], "main");
        assert!(v.get("memoria_url").is_none());
        assert!(v.get("memoria_key").is_none());
        assert!(v.get("retrieval_top_k").is_none());
        assert_eq!(v["workspace"]["k"], 1);
        // Static environment (cache-safe) and volatile environment
        // (post-cache) are exposed as separate fields so the bridge can
        // route them to the correct cache scope without having to re-
        // parse a single blob.
        let env_static = v["environment_static"].as_str().unwrap();
        assert!(
            env_static.contains("## Environment"),
            "environment_static should carry the ## Environment header"
        );
        assert!(
            !env_static.contains("- Git branch:"),
            "environment_static must not contain git branch (would break cache)"
        );
        assert!(
            !env_static.contains("- CWD:"),
            "environment_static must not duplicate the typed CWD"
        );
        // environment_volatile may be empty outside a git repo but must
        // be present as a typed field so downstream can always read it.
        assert!(v.get("environment_volatile").is_some());
    }

    #[test]
    fn base_profile_reuses_the_supplied_workspace_observation() {
        let directory = tempfile::tempdir().unwrap();
        let manifest = directory.path().join("Cargo.toml");
        std::fs::write(&manifest, "[package]\nname = \"snapshot\"\n").unwrap();
        let observed = crate::edge_prompt_context::detect_workspace_context(directory.path());
        std::fs::remove_file(manifest).unwrap();

        let profile = build_base_edge_profile_value(
            directory.path().to_string_lossy().as_ref(),
            None,
            observed.clone(),
        );
        assert_eq!(profile["workspace"], observed);
        assert!(
            profile["environment_static"]
                .as_str()
                .is_some_and(|text| text.contains("Cargo.toml (rust)")),
            "environment rendering must consume the supplied observation instead of rescanning cwd: {profile}"
        );
    }

    #[test]
    fn typed_runtime_volatile_lane_preserves_delivery_semantics() {
        let mut edge_profile = Map::new();
        edge_profile.insert(
            EDGE_PROFILE_KEY_RUNTIME_VOLATILE_INJECTIONS.to_string(),
            json!([
                {
                    "kind": "policy_advisory",
                    "delivery_class": "advisory_evidence",
                    "payload": {
                        "advisories": [{"kind": "repetition", "severity": "low"}],
                        "round": 9, "round_index": 9
                    },
                    "round_index": 4
                },
                {
                    "kind": "active_turn_frame",
                    "delivery_class": "required_context",
                    "payload": {"latest_user_goal": "latest user goal"},
                    "round_index": 4,
                    "authority_lifetime": "current_user_turn"
                },
                {
                    "kind": "runtime_policy_feedback",
                    "delivery_class": "decision_feedback",
                    "payload": {"revision": 3, "entries": ["search_fanout"], "round": 9, "round_index": 9},
                    "round_index": 4
                },
                {
                    "kind": "self_status",
                    "delivery_class": "telemetry_only",
                    "payload": "cache=86%",
                    "round_index": 4
                }
            ]),
        );

        let injections = edge_profile_runtime_volatile_injections(&edge_profile);
        assert_eq!(injections.len(), 4);
        assert_eq!(
            injections[0].delivery_class,
            VolatileDeliveryClass::AdvisoryEvidence
        );
        assert_eq!(
            injections[1].delivery_class,
            VolatileDeliveryClass::RequiredContext
        );
        assert_eq!(
            injections[1].authority_lifetime,
            Some(astra_turn_types::RuntimeAuthorityLifetime::CurrentUserTurn)
        );
        assert_eq!(
            injections[2].delivery_class,
            VolatileDeliveryClass::DecisionFeedback
        );
        assert_eq!(
            injections[3].delivery_class,
            VolatileDeliveryClass::TelemetryOnly
        );
        assert_eq!(injections[0].payload["advisories"][0]["kind"], "repetition");
        assert!(
            injections[1]
                .render_for_prompt()
                .expect("required prompt form")
                .contains("<runtime-required-context>")
        );
        assert!(
            injections[1]
                .render_for_prompt()
                .unwrap()
                .contains("\"round_index\":4")
        );
        assert!(injections[3].render_for_prompt().is_none());
        for (injection, tag) in [
            (&injections[0], "<runtime-advisory-evidence>"),
            (&injections[2], "<runtime-decision-feedback>"),
        ] {
            let prompt = injection.render_for_prompt().expect("advisory prompt form");
            assert!(prompt.contains(tag));
            assert!(prompt.contains("\"round\":9"));
            assert!(prompt.contains("\"round_index\":9"));
            assert!(prompt.contains("\"authority\":\"advisory_evidence_only\""));
            assert!(prompt.contains("consistent with the user request"));
            assert!(prompt.contains("Repetition alone does not establish lack of progress"));
            assert!(
                prompt
                    .contains("authorized verification, sampling, waiting, and evidence recovery")
            );
            // Runtime chronology stays in the typed lane. Repeating the same
            // evidence on a later round must not rewrite the provider prefix.
            let mut later = injection.clone();
            later.round_index += 1;
            assert_eq!(later.render_for_prompt().as_deref(), Some(prompt.as_str()));
            assert_ne!(
                serde_json::to_value(injection).unwrap(),
                serde_json::to_value(&later).unwrap(),
            );
            later.payload = json!({"evidence": "new observation"});
            assert_ne!(later.render_for_prompt().as_deref(), Some(prompt.as_str()));
        }
    }

    #[test]
    fn typed_runtime_volatile_lane_rejects_untyped_objects() {
        let mut edge_profile = Map::new();
        edge_profile.insert(
            EDGE_PROFILE_KEY_RUNTIME_VOLATILE_INJECTIONS.to_string(),
            json!([
                {
                    "kind": "policy_advisory",
                    "payload": "missing delivery class",
                    "round_index": 1
                },
                "free-form fallback must not be accepted"
            ]),
        );

        assert!(edge_profile_runtime_volatile_injections(&edge_profile).is_empty());
    }

    #[test]
    fn typed_runtime_volatile_lane_rejects_unknown_authority_lifetime() {
        let mut edge_profile = Map::new();
        edge_profile.insert(
            EDGE_PROFILE_KEY_RUNTIME_VOLATILE_INJECTIONS.to_string(),
            json!([{
                "kind": "canonical_work_state",
                "delivery_class": "required_context",
                "payload": {"schema": "canonical_work_state.v1"},
                "round_index": 1,
                "authority_lifetime": "future_lifetime"
            }]),
        );

        assert!(edge_profile_runtime_volatile_injections(&edge_profile).is_empty());
    }
}
