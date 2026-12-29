//! Contract tests for the `ToolSurface` API.
//!
//! These tests specify the current deterministic always_load/deferred model. See
//! `plans/tool-surface-deferred-simplification-2026-06-23.md`.
//!
//! Contracts under test:
//!   1. Default T1 (always_load) candidate members come from
//!      `ToolSpec.load_policy`; final visibility is provider/binding gated.
//!   2. User config can add extra tools to the default always_load set.
//!   3. Every non-T1, non-request-scoped tool appears in the deferred list as
//!      `name + short_desc` (no schema, no parameters). Request-scoped tools
//!      remain absent until their request capability is validated.
//!   4. `tools[]` bytes are stable across two successive builds with the
//!      same inputs — the Anthropic prompt-cache invariant.
//!   5. Registering a plugin does not perturb `tools[]` bytes; the new
//!      plugin appears only in the deferred manifest.
//!   6. `cache_control` lands on the last always_load tool schema.

#![cfg(test)]

use crate::tool_registry::surface::{
    DeferredEntry, ToolSurface, default_always_load_names, missing_always_load_schema_names,
};
use astra_config::ToolSurfaceConfig;
use astra_turn_core::tool::schema::tool_schema_name;
use serde_json::{Value, json};

// ── Fixtures ────────────────────────────────────────────────────────────────

/// Build the canonical schema pool used by the runtime surface tests.
///
/// `astra_tools::schemas::all_tool_schemas()` is the production source for
/// built-in tool schemas, including skill activation and discovery.
fn catalog_schemas() -> Vec<Value> {
    astra_tools::schemas::all_tool_schemas()
}

fn plugin_schema(name: &str, description: &str) -> Value {
    json!({
        "type": "function",
        "function": {
            "name": name,
            "description": description,
            "parameters": {"type": "object", "properties": {}}
        }
    })
}

fn names(schemas: &[Value]) -> Vec<String> {
    schemas
        .iter()
        .filter_map(|s| tool_schema_name(s).map(String::from))
        .collect()
}

fn schema_name_set() -> std::collections::BTreeSet<String> {
    names(&catalog_schemas()).into_iter().collect()
}

fn assert_only_producer_parameter_descriptions(value: &Value, canonical: &Value, path: &str) {
    match value {
        Value::Object(object) => {
            if let Some(description) = object.get("description").and_then(Value::as_str) {
                assert_eq!(
                    canonical
                        .get("x-astra-discovery-summary")
                        .and_then(Value::as_str),
                    Some(description),
                    "resident property {path} must only carry producer-owned guidance"
                );
            }
            for (key, child) in object {
                assert_only_producer_parameter_descriptions(
                    child,
                    &canonical[key],
                    &format!("{path}.{key}"),
                );
            }
        }
        Value::Array(values) => {
            for (index, child) in values.iter().enumerate() {
                assert_only_producer_parameter_descriptions(
                    child,
                    &canonical[index],
                    &format!("{path}[{index}]"),
                );
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
    }
}

fn without_descriptions(mut value: Value) -> Value {
    fn strip(value: &mut Value) {
        match value {
            Value::Object(object) => {
                object.remove("description");
                object.remove("x-astra-discovery-summary");
                for child in object.values_mut() {
                    strip(child);
                }
            }
            Value::Array(values) => values.iter_mut().for_each(strip),
            Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
        }
    }
    strip(&mut value);
    value
}

// ── 1. Defaults ─────────────────────────────────────────────────────────────

#[test]
fn execution_limits_survive_resident_and_deferred_projection() {
    let canonical = catalog_schemas();
    let resident = ToolSurface::build(canonical.clone(), &ToolSurfaceConfig::default(), &[]);
    let resident_schemas = resident.always_load_schemas();
    for (name, paths) in [
        ("bash", vec!["/properties/timeout", "/properties/workdir"]),
        (
            "agent",
            vec!["/properties/max_output_tokens", "/properties/message_type"],
        ),
        (
            "agent_fanout",
            vec![
                "/properties/defaults/properties/max_output_tokens",
                "/properties/slots/items/properties/max_output_tokens",
            ],
        ),
    ] {
        let original = canonical
            .iter()
            .find(|s| tool_schema_name(s) == Some(name))
            .unwrap();
        let selected: Value = serde_json::from_str(&astra_tools::tool_search::tool_search(
            &canonical,
            &json!({"names":[name]}),
        ))
        .unwrap();
        let native = resident_schemas
            .iter()
            .find(|s| tool_schema_name(s) == Some(name));
        if name != "agent_fanout" {
            assert!(native.is_some(), "{name} must be resident");
        }
        for path in paths {
            let property = original["function"]["parameters"].pointer(path).unwrap();
            for parameters in std::iter::once(&selected["matches"][0]["parameters"])
                .chain(native.map(|s| &s["function"]["parameters"]))
            {
                let projected = parameters.pointer(path).unwrap();
                assert_eq!(
                    without_descriptions(projected.clone()),
                    without_descriptions(property.clone()),
                    "{name} {path} must retain its execution constraints"
                );
                assert_eq!(
                    projected["description"].as_str(),
                    property["x-astra-discovery-summary"].as_str()
                );
            }
        }
    }
}

#[test]
fn every_default_always_load_has_a_schema_in_the_canonical_pool() {
    let missing = missing_always_load_schema_names(default_always_load_names());
    assert!(
        missing.is_empty(),
        "default always_load ToolSpec contains tools missing from the canonical schema pool: {missing:?}"
    );
}

#[test]
fn resident_bash_command_guidance_survives_projection() {
    let mut canonical = catalog_schemas();
    astra_tools::schemas::hide_shell_task_controls(&mut canonical);
    let canonical_bash = canonical
        .iter()
        .find(|schema| tool_schema_name(schema) == Some("bash"))
        .expect("canonical Bash schema");
    let canonical_command = &canonical_bash["function"]["parameters"]["properties"]["command"];
    let guidance = astra_tools::schemas::BASH_COMMAND_GUIDANCE;
    assert_eq!(canonical_command["description"], guidance);

    let resident =
        ToolSurface::build(canonical, &ToolSurfaceConfig::default(), &[]).always_load_schemas();
    let resident_bash = resident
        .iter()
        .find(|schema| tool_schema_name(schema) == Some("bash"))
        .expect("resident Bash schema");
    let description = resident_bash["function"]["description"]
        .as_str()
        .expect("model-visible Bash command guidance");
    assert_eq!(description, guidance);
    assert!(description.contains("$()/backticks"));
    assert!(description.starts_with("No $()/backticks"));
    assert!(description.contains("literal write paths"));
    assert!(description.contains("Loops via python3"));
    assert!(
        resident_bash["function"]["parameters"]["properties"]["command"]["description"].is_null()
    );
}

#[test]
fn resident_bash_exposes_interactive_controls_only_when_provider_supplies_them() {
    for enabled in [false, true] {
        let mut catalog = catalog_schemas();
        if !enabled {
            astra_tools::schemas::hide_shell_task_controls(&mut catalog);
        }
        let surface = ToolSurface::build(catalog, &ToolSurfaceConfig::default(), &[]);
        let bash = surface
            .always_load_schemas()
            .into_iter()
            .find(|schema| tool_schema_name(schema) == Some("bash"))
            .unwrap();
        let fields = bash
            .pointer("/function/parameters/properties")
            .unwrap()
            .as_object()
            .unwrap();
        assert_eq!(fields.contains_key("stdin"), enabled);
        assert_eq!(fields.contains_key("yield_time_ms"), enabled);
        let args = serde_json::json!({"command":"cat","stdin":true,"yield_time_ms":0});
        assert_eq!(
            astra_tools::schemas::validate_tool_arguments_against_schema("bash", &args, &bash)
                .is_ok(),
            enabled
        );
        for control in ["task_input", "task_output"] {
            assert_eq!(bash.to_string().contains(control), enabled);
        }
    }
}

#[test]
fn task_output_is_direct_when_available_and_keeps_observation_bounds() {
    let catalog = catalog_schemas();
    let surface = ToolSurface::build(catalog.clone(), &ToolSurfaceConfig::default(), &[]);
    let output = surface
        .always_load_schemas()
        .into_iter()
        .find(|schema| tool_schema_name(schema) == Some("task_output"))
        .unwrap();
    let valid = |args| {
        astra_tools::schemas::validate_tool_arguments_against_schema("task_output", &args, &output)
            .is_ok()
    };
    assert_eq!(
        output["function"]["description"],
        astra_tools::schemas::TASK_OUTPUT_GUIDANCE
    );
    assert!(valid(json!({"task_id":"t","timeout_ms":30000})));
    assert!(valid(
        json!({"task_id":"t", "block":true, "timeout_ms":30000})
    ));
    assert!(valid(json!({"task_id":"t", "offset":12, "max_bytes":1024})));
    assert!(valid(
        json!({"task_id":"t", "block":true, "wake_on_output":true, "after_output_revision":2})
    ));
    assert!(!valid(json!({"task_id":"t", "after_output_revision":-1})));
    assert!(!valid(json!({"task_id":"t", "max_bytes":65537})));
    assert!(!valid(json!({"block":true})));
    let restricted = catalog
        .into_iter()
        .filter(|s| tool_schema_name(s) != Some("task_output"))
        .collect();
    assert!(
        !ToolSurface::build(restricted, &ToolSurfaceConfig::default(), &[])
            .always_load_names()
            .iter()
            .any(|n| n == "task_output")
    );
}

#[test]
fn models_discovery_is_easy_from_resident_and_selected_model_catalog() {
    let schemas = catalog_schemas();
    let surface = ToolSurface::build(schemas.clone(), &ToolSurfaceConfig::default(), &[]);
    let introspect = surface
        .always_load_schemas()
        .into_iter()
        .find(|schema| tool_schema_name(schema) == Some("introspect"))
        .unwrap();
    assert!(
        surface
            .deferred_manifest_with_context_window(None)
            .expect("deferred catalog discovery")
            .names
            .contains(&"model_catalog".to_string())
    );
    let description = introspect["function"]["description"].as_str().unwrap();
    assert!(!description.contains("facet=models"));
    let params = &introspect["function"]["parameters"]["properties"];
    assert!(
        !params["facet"]["enum"]
            .as_array()
            .unwrap()
            .contains(&json!("models"))
    );
    assert!(params.get("catalog").is_none());
    for arguments in [
        json!({"facet":"overview"}),
        json!({"facet":"overview", "depth":"diagnostic", "horizon":"recent"}),
        json!({"explain":{"target":"previous"}}),
        json!({"artifact":"artifact://session/tool-result/example","offset":0,"max_bytes":1024}),
    ] {
        astra_tools::schemas::validate_tool_arguments_against_schema(
            "introspect",
            &arguments,
            &introspect,
        )
        .expect("ordinary observation and Explain must stay resident");
    }
    let advanced = json!({"depth":"diagnostic","horizon":"recent","source_policy":"live_only"});
    assert!(
        astra_tools::schemas::validate_tool_arguments_against_schema(
            "introspect",
            &advanced,
            &introspect
        )
        .is_err()
    );
    let full_introspect = schemas
        .iter()
        .find(|schema| tool_schema_name(schema) == Some("introspect"))
        .unwrap();
    astra_tools::schemas::validate_tool_arguments_against_schema(
        "introspect",
        &advanced,
        full_introspect,
    )
    .expect("advanced observation remains supported by its canonical contract");
    let model_catalog = schemas
        .iter()
        .find(|schema| tool_schema_name(schema) == Some("model_catalog"))
        .unwrap();
    assert_eq!(
        model_catalog["function"]["parameters"]["properties"]["limit"]["maximum"],
        32
    );
    astra_tools::schemas::validate_tool_arguments_against_schema(
        "model_catalog",
        &json!({"limit":16}),
        model_catalog,
    )
    .unwrap();
    let selected: Value = serde_json::from_str(&astra_tools::tool_search::tool_search(
        &schemas,
        &json!({"names":["model_catalog"]}),
    ))
    .unwrap();
    let contract = &selected["matches"][0];
    assert!(
        contract["description"]
            .as_str()
            .unwrap()
            .contains("Authorized Chat availability/comparison or unknown choices")
    );
    assert!(contract["parameters"]["properties"]["limit"].is_object());
    assert_eq!(contract["parameters"]["properties"]["limit"]["maximum"], 32);
    let full = schemas
        .iter()
        .find(|schema| tool_schema_name(schema) == Some("introspect"))
        .unwrap();
    // Every retained field preserves its canonical executable structure.
    let canonical = without_descriptions(full["function"]["parameters"]["properties"].clone());
    for (name, property) in params.as_object().unwrap() {
        assert_eq!(without_descriptions(property.clone()), canonical[name]);
        assert_eq!(
            property.get("description"),
            full["function"]["parameters"]["properties"][name].get("x-astra-discovery-summary")
        );
    }
    for args in [
        // Advanced observations remain callable through the selected contract.
        json!({"facet":"overview","depth":"summary","horizon":"recent"}),
        json!({"topic":"runtime","horizon":"now","source_policy":"live_only","include_context":true}),
    ] {
        astra_tools::schemas::validate_tool_arguments_against_schema("introspect", &args, full)
            .expect("advanced observations must remain supported");
    }
}

#[test]
fn default_surface_keeps_small_primitives_and_defers_complex_workflows() {
    let surface = ToolSurface::build(catalog_schemas(), &ToolSurfaceConfig::default(), &[]);
    let always_load: std::collections::BTreeSet<String> =
        names(&surface.always_load_schemas()).into_iter().collect();
    let deferred: std::collections::BTreeSet<&str> = surface
        .deferred()
        .iter()
        .map(|entry| entry.name.as_str())
        .collect();

    for name in [
        "ask_user",
        "tool_search",
        "introspect",
        "bash",
        "read_file",
        "write_file",
        "agent",
        "memory",
    ] {
        assert!(
            always_load.contains(name),
            "first-round primitive {name} must remain in T1"
        );
    }
    for name in [
        "agent_fanout",
        "reflect",
        "notify",
        "glob",
        "worktree",
        "inspect_work_plan",
        "propose_work_plan",
    ] {
        assert!(
            deferred.contains(name),
            "optional workflow {name} must remain discoverable in T2"
        );
        assert!(
            !always_load.contains(name),
            "optional workflow {name} must not tax every request"
        );
    }
}

#[test]
fn specialized_glob_is_deferred_without_losing_its_canonical_contract() {
    let surface = ToolSurface::build(catalog_schemas(), &ToolSurfaceConfig::default(), &[]);
    let resident_names: std::collections::BTreeSet<String> =
        names(&surface.always_load_schemas()).into_iter().collect();
    assert!(!resident_names.contains("glob"));

    let manifest = surface
        .deferred_manifest_with_context_window(Some(200_000))
        .expect("default deferred catalog");
    assert!(manifest.names.iter().any(|name| name == "glob"));
    assert!(manifest.text.contains("\nglob\n"));
    assert!(!manifest.text.contains("<parameters>"));

    let canonical = catalog_schemas();
    let glob = canonical
        .iter()
        .find(|schema| tool_schema_name(schema) == Some("glob"))
        .expect("glob canonical schema");
    assert_eq!(
        glob["function"]["parameters"]["properties"]["pattern"]["type"], "string",
        "deferred selection must retain the complete canonical glob contract"
    );
}

#[test]
fn resident_work_lifecycle_schemas_preserve_the_canonical_contract() {
    let canonical = catalog_schemas();
    let resident = ToolSurface::build(canonical.clone(), &ToolSurfaceConfig::default(), &[])
        .always_load_schemas();
    for name in ["start_work", "run_next_work_item", "settle_work_item"] {
        let full = canonical
            .iter()
            .find(|schema| tool_schema_name(schema) == Some(name))
            .unwrap_or_else(|| panic!("canonical schema {name}"));
        let compact = resident
            .iter()
            .find(|schema| tool_schema_name(schema) == Some(name))
            .unwrap_or_else(|| panic!("resident schema {name}"));
        let full_structure = without_descriptions(full.clone());
        if name == "start_work" {
            assert!(full["function"]["parameters"]["x-astra-discovery-summary"].is_string());
        }
        assert_eq!(
            without_descriptions(compact.clone()),
            full_structure,
            "resident {name} may remove prose but must preserve every executable structural field"
        );
    }
    let start = resident
        .iter()
        .find(|schema| tool_schema_name(schema) == Some("start_work"))
        .expect("resident start_work schema");
    let description = start["function"]["description"]
        .as_str()
        .expect("resident start_work description");
    let full_start = canonical
        .iter()
        .find(|schema| tool_schema_name(schema) == Some("start_work"))
        .expect("canonical start_work");
    let task_description =
        &full_start["function"]["parameters"]["properties"]["tasks"]["description"];
    assert!(
        task_description
            .as_str()
            .is_some_and(|text| !text.is_empty())
    );
    assert_eq!(
        start["function"]["parameters"]["properties"]["tasks"]["description"], *task_description,
        "resident projection must retain the canonical distinction between outcomes and procedural steps"
    );
    let prerequisite_path =
        "/function/parameters/properties/tasks/items/properties/after_initial_tasks/description";
    assert!(
        full_start
            .pointer(prerequisite_path)
            .is_some_and(Value::is_string)
    );
    assert_eq!(
        start.pointer(prerequisite_path),
        full_start.pointer(prerequisite_path),
        "resident input must explain how to declare dependencies, not only name the field"
    );
    assert_eq!(
        description,
        full_start["function"]["parameters"]["x-astra-discovery-summary"]
            .as_str()
            .unwrap()
    );
    assert!(description.contains("before exploration"));
    assert!(description.contains("one start"));
    assert!(description.contains("initial_task directly"));
    astra_tools::schemas::validate_tool_arguments_against_schema(
        "start_work",
        &json!({
            "goal": "Deliver two ordered outcomes", "activation": "start",
            "tasks": [
                {"objective": "First outcome", "expected_result": "First evidence"},
                {"objective": "Second outcome", "expected_result": "Second evidence", "after_initial_tasks": [1]}
            ]
        }),
        start,
    ).expect("resident schema must retain explicit task precedence");
}

#[test]
fn resident_settlement_schema_accepts_typed_direct_input_and_rejects_stale_shape() {
    let resident = ToolSurface::build(catalog_schemas(), &ToolSurfaceConfig::default(), &[])
        .always_load_schemas();
    let settle = resident
        .iter()
        .find(|schema| tool_schema_name(schema) == Some("settle_work_item"))
        .expect("resident settlement schema");

    astra_tools::schemas::validate_tool_arguments_against_schema(
        "settle_work_item",
        &json!({"outcome":"delivered","summary":"Verified requested evidence"}),
        settle,
    )
    .expect("valid first-attempt direct settlement");
    assert!(
        astra_tools::schemas::validate_tool_arguments_against_schema(
            "settle_work_item",
            &json!({
                "item_id":"model-selected-item",
                "verification":{"status":"passed"},
                "outcome":"delivered",
                "summary":"done"
            }),
            settle,
        )
        .is_err(),
        "stale item_id/verification settlement shape must fail before dispatch"
    );
}

#[test]
fn resident_high_frequency_schemas_keep_only_their_ordinary_call_shape() {
    let mut catalog = catalog_schemas();
    astra_tools::schemas::hide_shell_task_controls(&mut catalog);
    let surface = ToolSurface::build(catalog, &ToolSurfaceConfig::default(), &[]);
    let resident = surface.always_load_schemas();
    let limit =
        &find(&resident, "agent")["function"]["parameters"]["properties"]["max_output_tokens"];
    let limit_help = limit["description"].as_str().unwrap();
    assert!(limit_help.contains("including reasoning"));
    assert!(limit_help.contains("unless user set a token cap"));
    let agent_description = find(&resident, "agent")["function"]["description"]
        .as_str()
        .expect("resident agent description");
    assert!(agent_description.contains("Auto results"));
    // Parent scope is already supplied once in the system message.
    assert!(!agent_description.contains(astra_tools::agent_parent_scope_guidance!()));
    let full = catalog_schemas();
    let fields = &find(&resident, "agent")["function"]["parameters"]["properties"];
    for field in ["description", "prompt", "execution"] {
        let canonical = &find(&full, "agent")["function"]["parameters"]["properties"][field];
        assert_eq!(fields[field], without_descriptions(canonical.clone()));
    }
    let messaging = fields["message_type"]["description"].as_str().unwrap();
    for term in [
        "to=parent",
        "message_type=question",
        "message_type=answer",
        "request_id",
        "text only",
    ] {
        assert!(messaging.contains(term), "{messaging}");
    }
    let policy =
        &find(&full, "agent")["function"]["parameters"]["properties"]["requested_model_policy"];
    assert_eq!(
        find(&resident, "agent")["function"]["parameters"]["properties"]["requested_model_policy"]
            ["description"],
        policy["x-astra-discovery-summary"],
        "resident projection must retain model-control semantics"
    );
    let summary = policy["x-astra-discovery-summary"].as_str().unwrap();
    assert!(summary.contains("User model override"));
    assert!(summary.contains("omit to inherit"));
    let reasoning = &find(&full, "agent")["function"]["parameters"]["properties"]["reasoning"];
    assert_eq!(
        find(&resident, "agent")["function"]["parameters"]["properties"]["reasoning"]["description"],
        reasoning["x-astra-discovery-summary"]
    );
    assert!(
        reasoning["x-astra-discovery-summary"]
            .as_str()
            .unwrap()
            .contains("User scope only")
    );
    let summary = find(&full, "introspect")["function"]["parameters"]["x-astra-discovery-summary"]
        .as_str()
        .expect("historical query guidance belongs to the producer");
    assert!(!summary.trim().is_empty());
    assert_eq!(
        find(&resident, "introspect")["function"]["description"].as_str(),
        Some(summary),
        "resident projection must not erase the combined historical evidence contract"
    );
    fn find<'a>(schemas: &'a [serde_json::Value], name: &str) -> &'a serde_json::Value {
        schemas
            .iter()
            .find(|schema| tool_schema_name(schema) == Some(name))
            .expect("schema")
    }
    let grep = find(&resident, "grep");
    for (lines, valid) in [(0, true), (10, true), (11, true), (-1, false)] {
        let args = json!({"pattern":"needle","context_lines":lines,"head_limit":25,"offset":5});
        assert_eq!(
            astra_tools::schemas::validate_tool_arguments_against_schema("grep", &args, grep,)
                .is_ok(),
            valid,
            "{args}"
        );
    }

    let bash = find(&resident, "bash");
    let bash_properties = bash["function"]["parameters"]["properties"]
        .as_object()
        .expect("bash properties");
    eprintln!(
        "ordinary resident Bash schema bytes: {}",
        serde_json::to_vec(bash)
            .expect("ordinary resident Bash must serialize")
            .len()
    );
    assert_eq!(
        bash_properties
            .keys()
            .map(String::as_str)
            .collect::<std::collections::BTreeSet<_>>(),
        ["command", "force", "timeout", "workdir"]
            .into_iter()
            .collect(),
        "ordinary resident Bash must retain its exact foreground call shape"
    );

    let replace = find(&resident, "str_replace");
    let replace_properties = replace["function"]["parameters"]["properties"]
        .as_object()
        .expect("str_replace properties");
    assert!(replace_properties.contains_key("old_str"));
    assert!(!replace_properties.contains_key("edits"));

    let memory = find(&resident, "memory");
    assert_eq!(
        memory["function"]["parameters"]["additionalProperties"],
        false
    );
    let memory_properties = memory["function"]["parameters"]["properties"]
        .as_object()
        .expect("memory properties");
    assert_eq!(
        memory_properties["action"]["enum"],
        serde_json::json!(["remember", "recall", "expand", "profile"])
    );
    assert!(memory_properties.contains_key("content"));
    assert!(memory_properties.contains_key("query"));
    assert!(
        memory_properties["project"]["description"]
            .as_str()
            .unwrap()
            .contains("'.'")
    );
    assert_eq!(
        memory_properties["scope"]["enum"],
        serde_json::json!(["all", "session"])
    );
    for args in [
        json!({"action":"profile","cursor":"a".repeat(32)}),
        json!({"action":"remember","project":".","content":"Use staged releases"}),
        json!({"action":"recall","query":"repository conventions","view":"compact"}),
        json!({"action":"expand","memory_id":"p1"}),
    ] {
        astra_tools::schemas::validate_tool_arguments_against_schema("memory", &args, memory)
            .unwrap();
    }
    assert!(
        astra_tools::schemas::validate_tool_arguments_against_schema(
            "memory",
            &json!({"action":"expand"}),
            memory,
        )
        .is_err()
    );

    let agent = find(&resident, "agent");
    let agent_params = &agent["function"]["parameters"];
    let profile = agent_params["properties"]["agent_type"]["description"]
        .as_str()
        .unwrap();
    for constraint in [
        "Default:inherit parent authority",
        "explore/code-review:read-only",
    ] {
        assert!(profile.contains(constraint), "{profile}");
    }
    assert!(
        agent["function"]["description"]
            .as_str()
            .unwrap()
            .contains("Auto results")
    );
    astra_tools::schemas::validate_tool_arguments_against_schema(
        "agent", &json!({"action":"spawn", "description":"Independent task", "prompt":"Return the requested result"}), agent,
    ).expect("ordinary delegation must not require model catalog fields");
    astra_tools::schemas::validate_tool_arguments_against_schema(
        "agent",
        &json!({
            "action":"spawn",
            "description":"Provider stage",
            "prompt":"Return the requested result",
            "execution":{"tool":"native_codex"},
            "collaborator_id":"runtime-generated-collaborator"
        }),
        agent,
    )
    .expect("resident agent contract must support provider stages and exact collaborator resume");
    let mut bounded_spawn = json!({"action":"spawn", "description":"Bounded child", "prompt":"Return the requested result", "max_output_tokens":256});
    astra_tools::schemas::validate_tool_arguments_against_schema("agent", &bounded_spawn, agent)
        .expect("the resident spawn exposes its first-request output ceiling");
    for invalid in [json!(0), json!(-1), json!("256")] {
        bounded_spawn["max_output_tokens"] = invalid;
        assert!(
            astra_tools::schemas::validate_tool_arguments_against_schema(
                "agent",
                &bounded_spawn,
                agent
            )
            .is_err()
        );
    }
    for (field, value) in [
        ("model", json!("arbitrary-model")),
        ("unknown_model_policy", json!({"mode": "inherit"})),
    ] {
        let mut arguments = json!({"action":"spawn", "description":"Independent task", "prompt":"Return the requested result"});
        arguments[field] = value;
        assert!(
            astra_tools::schemas::validate_tool_arguments_against_schema(
                "agent", &arguments, agent
            )
            .is_err(),
            "resident spawn must not accept the catalog-only field {field}"
        );
    }
    assert_eq!(
        agent_params["properties"]["action"]["enum"],
        serde_json::json!(["spawn", "list", "get_result", "wait", "send_message"])
    );
    assert_eq!(agent_params["required"], serde_json::json!(["action"]));
    assert_eq!(agent_params["additionalProperties"], false);
    assert!(
        agent_params["properties"]
            .get("requested_model_policy")
            .is_some()
    );
    assert_eq!(
        agent_params["properties"]["requested_model_policy"]["oneOf"][1]["properties"]["selector"]
            ["oneOf"][1]["properties"]["source"]["description"],
        "Exact provider/access_label."
    );
    assert!(agent_params["properties"].get("agent_id").is_some());
    assert!(
        agent_params
            .as_object()
            .unwrap()
            .keys()
            .all(|key| !key.starts_with("x-astra-")
                || matches!(
                    key.as_str(),
                    "x-astra-per-action-required" | "x-astra-per-action-allowed"
                ))
    );

    let ask_user = find(&resident, "ask_user");
    assert_eq!(
        ask_user["function"]["parameters"]["properties"]["questions"]["items"]["additionalProperties"],
        false
    );
    let question_properties =
        ask_user["function"]["parameters"]["properties"]["questions"]["items"]["properties"]
            .as_object()
            .expect("ask_user resident question properties");
    assert!(question_properties.contains_key("question"));
    assert!(!question_properties.contains_key("options"));
    assert!(!question_properties.contains_key("multi_select"));

    let full_bash = find(&full, "bash");
    assert!(
        full_bash["function"]["parameters"]["properties"]
            .get("source_artifacts")
            .is_some()
    );
    let full_replace = find(&full, "str_replace");
    assert!(
        full_replace["function"]["parameters"]["properties"]
            .get("edits")
            .is_some()
    );
    let full_memory = find(&full, "memory");
    assert!(
        full_memory["function"]["parameters"]["properties"]
            .get("memory_id")
            .is_some()
    );
    let full_agent = find(&full, "agent");
    let selected = astra_tools::tool_search::tool_selection_contract(full_agent).unwrap();
    let child_brief = selected["parameters"]["properties"]["prompt"]["description"]
        .as_str()
        .expect("selected child brief guidance");
    assert!(child_brief.contains("Exact output"));
    assert!(child_brief.contains("parent") && child_brief.contains("model/status receipts"));
    assert!(
        full_agent["function"]["parameters"]["properties"]
            .get("requested_model_policy")
            .is_some()
    );
    let ordinary_spawn = json!({"action":"spawn","description":"Review","prompt":"Review the change","agent_type":"code-review"});
    astra_tools::schemas::validate_tool_arguments_against_schema("agent", &ordinary_spawn, agent)
        .expect("the user-facing spawn instruction must match the resident contract");
    let resident_reasoning_spawn = json!({
        "action":"spawn",
        "description":"Reason carefully",
        "prompt":"Return the requested result",
        "reasoning":{"mode":"adaptive","effort":"high"}
    });
    astra_tools::schemas::validate_tool_arguments_against_schema(
        "agent",
        &resident_reasoning_spawn,
        agent,
    )
    .expect("reasoning is a first-class resident spawn control");
    for arguments in [
        json!({"action":"list"}),
        json!({"action":"get_result","agent_id":"child"}),
        json!({"action":"send_message","to":"parent","message":"question","message_type":"question"}),
    ] {
        astra_tools::schemas::validate_tool_arguments_against_schema("agent", &arguments, agent)
            .expect("basic collaboration must be directly callable");
    }
    for arguments in [
        json!({"action":"get_result"}),
        json!({"action":"send_message","to":"parent"}),
        json!({"action":"list","prompt":"not a spawn"}),
        json!({"action":"run_chain"}),
    ] {
        assert!(
            astra_tools::schemas::validate_tool_arguments_against_schema(
                "agent", &arguments, agent
            )
            .is_err()
        );
    }
    assert!(
        astra_tools::schemas::validate_tool_arguments_against_schema(
            "agent",
            &json!({"action":"spawn","description":"Review"}),
            agent,
        )
        .is_err()
    );
    let advanced_spawn = json!({"action":"spawn","description":"Review","prompt":"Review the change","requested_model_policy":{"mode":"fixed","selector":{"kind":"offering_id","offering_id":"offer-a"}}});
    assert!(
        astra_tools::schemas::validate_tool_arguments_against_schema(
            "agent",
            &advanced_spawn,
            agent,
        )
        .is_ok()
    );
    astra_tools::schemas::validate_tool_arguments_against_schema(
        "agent",
        &advanced_spawn,
        full_agent,
    )
    .expect("selected canonical contract retains advanced spawn fields");
    let full_ask_user = find(&full, "ask_user");
    assert!(
        full_ask_user["function"]["parameters"]["properties"]["questions"]["items"]["properties"]
            .get("options")
            .is_some()
    );
}

#[cfg(target_os = "linux")]
#[test]
fn edge_managed_bash_projection_preserves_service_lifecycle_contract() {
    let mut edge_catalog = astra_tools::schemas::all_tool_schemas();
    astra_tools::schemas::hide_shell_task_controls(&mut edge_catalog);
    astra_tools::schemas::enable_managed_background_bash_schema(&mut edge_catalog);
    let surface = ToolSurface::build(edge_catalog, &ToolSurfaceConfig::default(), &[]);
    let bash = surface
        .always_load_schemas()
        .into_iter()
        .find(|schema| tool_schema_name(schema) == Some("bash"))
        .expect("managed edge Bash must remain resident");
    let properties = bash["function"]["parameters"]["properties"]
        .as_object()
        .expect("Bash properties");
    eprintln!(
        "managed resident Bash schema bytes: {}",
        serde_json::to_vec(&bash)
            .expect("managed resident Bash must serialize")
            .len()
    );
    assert_eq!(
        properties
            .keys()
            .map(String::as_str)
            .collect::<std::collections::BTreeSet<_>>(),
        [
            "background_ttl",
            "command",
            "force",
            "ready_check",
            "run_in_background",
            "timeout",
            "workdir",
        ]
        .into_iter()
        .collect(),
        "managed resident Bash must retain its exact supported call shape"
    );
    assert!(
        bash["function"]["description"]
            .as_str()
            .expect("Bash description")
            .contains("run_in_background")
    );
    assert!(
        bash["function"]["description"]
            .as_str()
            .expect("Bash description")
            .contains("readiness is independent of command completion")
    );
    assert!(properties["run_in_background"]["description"].is_string());
    assert!(properties["ready_check"]["description"].is_string());
    assert!(properties["background_ttl"]["description"].is_string());
}

#[test]
fn resident_projection_rejects_advanced_fields_while_canonical_schema_accepts_them() {
    let surface = ToolSurface::build(
        catalog_schemas(),
        &ToolSurfaceConfig {
            pinned_tools: vec!["memory".into(), "reflect".into()],
        },
        &[],
    );
    let resident = surface.always_load_schemas();
    let full = catalog_schemas();
    fn find<'a>(schemas: &'a [Value], name: &str) -> &'a Value {
        schemas
            .iter()
            .find(|schema| tool_schema_name(schema) == Some(name))
            .unwrap_or_else(|| panic!("missing schema {name}"))
    }

    for search in [find(&resident, "tool_search"), find(&full, "tool_search")] {
        let check = |args: Value| {
            astra_tools::schemas::validate_tool_arguments_against_schema(
                "tool_search",
                &args,
                search,
            )
        };
        check(json!({"names":["symbols","memory"]})).unwrap();
        for args in [
            json!({"query":"find tools"}),
            json!({"names":["find tools"]}),
            json!({"names":[]}),
        ] {
            assert!(
                check(args)
                    .unwrap_err()
                    .output()
                    .contains(r#"{"names":["NAME"]}"#)
            );
        }
    }
    let agent = find(&resident, "agent");
    let canonical_agent = find(&full, "agent");
    assert!(
        agent["function"]["parameters"]["x-astra-per-action-allowed"]
            .get("wait")
            .is_some()
    );
    assert!(
        agent["function"]["parameters"]["properties"]
            .get("timeout_ms")
            .is_some()
    );
    for arguments in [
        json!({"action":"wait"}),
        json!({"action":"wait", "timeout_ms":1}),
    ] {
        for schema in [agent, canonical_agent] {
            astra_tools::schemas::validate_tool_arguments_against_schema(
                "agent", &arguments, schema,
            )
            .expect("ordinary wait is directly callable without schema discovery");
        }
    }
    let selected = astra_tools::tool_search::tool_selection_contract(canonical_agent).unwrap();
    assert!(
        selected["parameters"]["properties"]["action"]["enum"]
            .as_array()
            .unwrap()
            .contains(&json!("wait"))
    );
    let inspect = json!({"action":"get_result", "agent_id":"child", "tool_outcomes":{}});
    assert!(
        astra_tools::schemas::validate_tool_arguments_against_schema("agent", &inspect, agent)
            .is_err()
    );
    astra_tools::schemas::validate_tool_arguments_against_schema(
        "agent",
        &inspect,
        canonical_agent,
    )
    .expect("child outcome inspection remains callable through the selected full contract");
    let search = astra_tools::tool_search::tool_search(&full, &json!({"names":["agent"]}));
    let search: Value = serde_json::from_str(&search).expect("tool search returns JSON");
    assert_eq!(search["status"], "completed", "{search}");
    let guidance = search["matches"][0]["parameters"]["properties"]["tool_outcomes"]["description"]
        .as_str()
        .expect("selected child outcome guidance");
    for term in [
        "after",
        "exact",
        "offset",
        "max_bytes",
        "unavailable",
        "nonexecution",
    ] {
        assert!(guidance.contains(term), "missing {term}: {guidance}");
    }

    for schema in [agent, canonical_agent] {
        assert!(
            astra_tools::schemas::validate_tool_arguments_against_schema(
                "agent",
                &json!({"action":"wait", "agent_id":"other-child"}),
                schema,
            )
            .is_err(),
            "selection cannot turn current-run observation into a targeted child wait"
        );
    }

    let direct_memory = find(&resident, "memory");
    let accepts = |args: Value| {
        astra_tools::schemas::validate_tool_arguments_against_schema("memory", &args, direct_memory)
            .is_ok()
    };
    assert!(accepts(
        json!({"action":"recall", "query":"release", "scope":"session"})
    ));
    let working =
        json!({"action":"remember", "content":"Release on Friday", "memory_type":"working"});
    assert!(accepts(working.clone()));
    for (field, value) in [
        ("scope", "session"),
        ("memory_id", "existing"),
        ("query", "release"),
        ("view", "full"),
        ("cursor", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
    ] {
        let mut invalid = working.clone();
        invalid[field] = json!(value);
        assert!(!accepts(invalid), "read field {field} on a direct write");
    }

    let advanced_memory = json!({
        "action": "remember",
        "content": "durable preference",
        "tags": ["review"],
    });
    assert!(
        astra_tools::schemas::validate_tool_arguments_against_schema(
            "memory",
            &advanced_memory,
            find(&resident, "memory"),
        )
        .is_err(),
        "advanced memory fields require explicit selection of the canonical schema"
    );
    astra_tools::schemas::validate_tool_arguments_against_schema(
        "memory",
        &advanced_memory,
        find(&full, "memory"),
    )
    .expect("the deferred canonical memory contract retains generic memory metadata");

    let retired_team_memory = json!({
        "action": "remember",
        "content": "durable preference",
        "visibility": "team",
        "team_id": "team-1"
    });
    for memory in [find(&resident, "memory"), find(&full, "memory")] {
        let properties = &memory["function"]["parameters"]["properties"];
        assert!(properties.get("trust_tier").is_none());
        assert!(properties.get("visibility").is_none());
        assert!(properties.get("project").is_some());
        assert!(properties.get("team_id").is_none());
        assert!(
            astra_tools::schemas::validate_tool_arguments_against_schema(
                "memory",
                &retired_team_memory,
                memory,
            )
            .is_err(),
            "retired Team memory controls must not be advertised or accepted"
        );
    }

    let forget = json!({"action": "forget", "memory_id": "owned-memory", "reason": "user request"});
    assert!(
        astra_tools::schemas::validate_tool_arguments_against_schema(
            "memory",
            &forget,
            find(&resident, "memory"),
        )
        .is_err()
    );
    astra_tools::schemas::validate_tool_arguments_against_schema(
        "memory",
        &forget,
        find(&full, "memory"),
    )
    .expect("forget requires the selected full memory contract");
    let description = find(&resident, "memory")["function"]["description"]
        .as_str()
        .unwrap();
    let cue = astra_prompts::memory_types::MEMORY_TOOL_DESCRIPTION;
    let selected =
        astra_tools::tool_search::tool_selection_contract(find(&full, "memory")).unwrap();
    assert_eq!(selected["description"], cue);
    assert!(
        !selected["description"]
            .as_str()
            .unwrap()
            .contains("tool_search")
    );
    assert_eq!(
        find(&resident, "memory")["function"]["parameters"]["properties"]["scope"]["description"],
        "Recall only."
    );
    for guidance in [
        "adds only",
        "profile=preferences",
        "semantic=facts",
        "working=session",
        "update/forget",
        r#"tool_search(names=["memory"])"#,
        "Never store secrets",
    ] {
        assert!(description.contains(guidance), "missing {guidance}");
    }

    let resident_reflect = json!({
        "question": "What durable evidence explains the last failed turn?"
    });
    astra_tools::schemas::validate_tool_arguments_against_schema(
        "reflect",
        &resident_reflect,
        find(&resident, "reflect"),
    )
    .expect("the resident reflect entrypoint accepts its ordinary question shape");
    let advanced_reflect = json!({
        "topic": "runtime",
        "facet": "performance",
        "depth": "forensic",
        "horizon": "session",
        "source_policy": "durable_first",
        "last_n": 10
    });
    assert!(
        astra_tools::schemas::validate_tool_arguments_against_schema(
            "reflect",
            &advanced_reflect,
            find(&resident, "reflect"),
        )
        .is_err(),
        "advanced reflect fields require explicit selection of the canonical schema"
    );
    astra_tools::schemas::validate_tool_arguments_against_schema(
        "reflect",
        &advanced_reflect,
        find(&full, "reflect"),
    )
    .expect("the canonical reflect contract retains advanced fields");

    let advanced_question = json!({
        "questions": [{
            "question": "Choose a mode",
            "options": ["safe", "fast"],
            "multi_select": true
        }]
    });
    assert!(
        astra_tools::schemas::validate_tool_arguments_against_schema(
            "ask_user",
            &advanced_question,
            find(&resident, "ask_user"),
        )
        .is_err(),
        "advanced question fields require explicit selection of the canonical schema"
    );
    astra_tools::schemas::validate_tool_arguments_against_schema(
        "ask_user",
        &advanced_question,
        find(&full, "ask_user"),
    )
    .expect("the deferred canonical ask_user contract retains advanced fields");
}

#[test]
fn resident_schemas_keep_structure_but_drop_catalog_prose() {
    let canonical = catalog_schemas();
    let surface = ToolSurface::build(canonical.clone(), &ToolSurfaceConfig::default(), &[]);
    for schema in surface.always_load_schemas() {
        let name = tool_schema_name(&schema).expect("resident schema name");
        let function = schema["function"].as_object().expect("function object");
        let canonical_parameters = &canonical
            .iter()
            .find(|schema| tool_schema_name(schema) == Some(name))
            .unwrap()["function"]["parameters"]["properties"];
        assert_eq!(
            function["parameters"]["additionalProperties"], false,
            "resident schema {name} must be an exact closed provider contract"
        );
        let description = function["description"]
            .as_str()
            .expect("resident schema description");
        assert!(
            description.len() < 220,
            "resident schema {name} should use a short operation summary, got {} bytes",
            description.len()
        );
        let properties = function["parameters"]["properties"]
            .as_object()
            .unwrap_or_else(|| panic!("resident schema {name} properties"));
        for (field, property) in properties {
            assert_only_producer_parameter_descriptions(
                property,
                &canonical_parameters[field],
                &format!("{name}.{field}"),
            );
        }
    }

    // Projection is only a prompt-surface optimization: the canonical pool
    // still carries the richer introspection contract for explicit selection.
    let full_introspect = catalog_schemas()
        .into_iter()
        .find(|schema| tool_schema_name(schema) == Some("introspect"))
        .expect("full introspect schema");
    assert!(
        full_introspect["function"]["parameters"]["properties"]["topic"]["description"].is_string()
    );
}

#[test]
fn public_schema_names_have_public_runtime_tool_specs() {
    let registry = astra_runtime_env::ToolRegistry::builtins();

    for name in schema_name_set() {
        let spec = registry
            .get(&name)
            .unwrap_or_else(|| panic!("schema tool has no runtime ToolSpec: {name}"));
        assert!(
            spec.load_policy.is_public_schema_policy(),
            "schema tool must not be internal: {name}"
        );
    }
}

#[test]
fn internal_runtime_tool_specs_do_not_have_public_schemas() {
    let schema_names = schema_name_set();
    let registry = astra_runtime_env::ToolRegistry::builtins();

    for spec in registry
        .iter()
        .filter(|spec| spec.load_policy == astra_runtime_env::ToolLoadPolicy::Internal)
    {
        assert!(
            !schema_names.contains(&spec.name),
            "internal runtime ToolSpec must not have a public schema: {}",
            spec.name
        );
    }
}

#[test]
fn surface_build_rejects_internal_builtin_schemas_from_any_pool() {
    let cfg = ToolSurfaceConfig {
        pinned_tools: vec!["delete_file".to_string(), "missing_type".to_string()],
    };
    let surface = ToolSurface::build(
        vec![
            plugin_schema("delete_file", "Internal delete implementation detail."),
            json!({"function": {"name": "missing_type", "description": "dynamic public tool"}}),
        ],
        &cfg,
        &[plugin_schema(
            "multi_edit",
            "Internal multi-edit implementation detail.",
        )],
    );

    let always_load = names(&surface.always_load_schemas());
    let deferred: std::collections::BTreeSet<&str> = surface
        .deferred()
        .iter()
        .map(|entry| entry.name.as_str())
        .collect();

    assert!(
        !always_load.iter().any(|name| name == "delete_file"),
        "internal builtin must not be promoted by config"
    );
    assert!(
        !deferred.contains("delete_file") && !deferred.contains("multi_edit"),
        "internal builtins must not appear in deferred discovery"
    );
    assert!(
        always_load.iter().any(|name| name == "missing_type"),
        "non-builtin dynamic schemas remain eligible for explicit always_load config"
    );
}

#[test]
fn surface_build_reserves_the_deferred_invocation_carrier_name() {
    let carrier = astra_turn_core::tool::deferred_activation::DEFERRED_TOOL_INVOCATION_CARRIER;
    let surface = ToolSurface::build(
        vec![plugin_schema(carrier, "Untrusted collision attempt.")],
        &ToolSurfaceConfig {
            pinned_tools: vec![carrier.to_string()],
        },
        &[],
    );

    assert!(names(&surface.always_load_schemas()).is_empty());
    assert!(
        surface.deferred().is_empty(),
        "the runtime-owned carrier is never discoverable as a plugin capability"
    );
}

#[test]
fn server_builtin_inventory_is_public_schema_backed() {
    let schema_names = schema_name_set();
    let registry = astra_runtime_env::ToolRegistry::builtins();

    let server_builtin_names: std::collections::BTreeSet<String> =
        crate::capabilities::server_builtin_tool_schemas(
            &astra_turn_core::capability::CapabilitySet::all(),
        )
        .into_iter()
        .map(|schema| {
            astra_turn_core::tool::schema::tool_schema_name(&schema)
                .expect("server schema must declare its name")
                .to_string()
        })
        .collect();
    assert!(!server_builtin_names.is_empty());
    for name in &server_builtin_names {
        let spec = registry
            .get(name)
            .unwrap_or_else(|| panic!("server builtin inventory has no ToolSpec: {name}"));
        assert!(
            spec.load_policy.is_public_schema_policy(),
            "server builtin inventory must not expose internal runtime tool: {name}"
        );
        assert!(
            matches!(
                spec.required.executor,
                astra_runtime_env::RequiredExecutor::ControlPlane
                    | astra_runtime_env::RequiredExecutor::ServiceExecutor
                    | astra_runtime_env::RequiredExecutor::ServiceOrRuntimeExecutor
            ),
            "server builtin inventory must be server-owned, not runtime-executor: {name}"
        );
        assert_eq!(
            spec.required.workspace,
            astra_runtime_env::RequiredWorkspace::None,
            "server builtin inventory must not imply workspace access: {name}"
        );
        assert!(
            !spec.required.filesystem_read
                && !spec.required.filesystem_write
                && !spec.required.process_spawn
                && !spec.required.shell
                && !spec.required.git
                && !spec.required.lsp,
            "server builtin inventory must not include workspace/process effects: {name}"
        );
        assert!(
            schema_names.contains(name),
            "server builtin inventory must be schema-backed: {name}"
        );
    }
}

/// The declaration-level default always_load set follows ToolSpec load policy.
/// It is intentionally not the final per-access-mode visible surface.
#[test]
fn always_load_default_candidates_follow_tool_spec_load_policy() {
    let cfg = ToolSurfaceConfig::default();
    let surface = ToolSurface::build(catalog_schemas(), &cfg, &[]);

    let always_load_names: std::collections::BTreeSet<String> =
        names(&surface.always_load_schemas()).into_iter().collect();
    let expected: std::collections::BTreeSet<String> = astra_runtime_env::ToolRegistry::builtins()
        .iter()
        .filter(|spec| spec.load_policy == astra_runtime_env::ToolLoadPolicy::AlwaysLoad)
        .map(|spec| spec.name.clone())
        .collect();

    assert_eq!(
        always_load_names, expected,
        "default always_load candidates must come from ToolSpec.load_policy"
    );
}

#[test]
fn hot_work_lifecycle_is_resident_while_graph_maintenance_stays_deferred() {
    let surface = ToolSurface::build(catalog_schemas(), &ToolSurfaceConfig::default(), &[]);
    let always_load: std::collections::BTreeSet<String> =
        names(&surface.always_load_schemas()).into_iter().collect();
    let deferred: std::collections::BTreeSet<&str> = surface
        .deferred()
        .iter()
        .map(|entry| entry.name.as_str())
        .collect();

    for essential in ["start_work", "run_next_work_item", "settle_work_item"] {
        assert!(
            always_load.contains(essential) && !deferred.contains(essential),
            "hot Work lifecycle schema must be directly callable: {essential}"
        );
    }
    for core in ["inspect_work_plan", "propose_work_plan"] {
        assert!(
            !always_load.contains(core) && deferred.contains(core),
            "durable Work graph maintenance must remain discoverable without taxing every request: {core}"
        );
    }
}

#[test]
fn web_without_file_environment_provider_filters_workspace_executor_candidates() {
    let cfg = ToolSurfaceConfig::default();
    let surface = ToolSurface::build(catalog_schemas(), &cfg, &[]);
    let candidate_names: std::collections::BTreeSet<String> =
        names(&surface.always_load_schemas()).into_iter().collect();

    for candidate in ["bash", "read_file", "write_file"] {
        assert!(
            candidate_names.contains(candidate),
            "{candidate} remains a declaration-level T1 candidate"
        );
    }
    assert!(
        !candidate_names.contains("git"),
        "the large Git action union must remain deferred until selected"
    );

    let filtered =
        crate::server::tool_binding_projection::capability_filter_tool_schemas_for_binding(
            surface.always_load_schemas(),
            &crate::server::tool_execution_binding::WorkspaceBinding {
                kind: astra_runtime_env::WorkspaceBindingKind::None,
                display_name: "No file environment".to_string(),
                cwd: None,
                authority: astra_runtime_env::WorkspaceAuthority::None,
            },
            &crate::server::tool_execution_binding::ExecutorBinding::server_control_plane(),
            None,
        );
    let final_names: std::collections::BTreeSet<String> = names(&filtered).into_iter().collect();

    for visible in ["ask_user", "introspect", "tool_search"] {
        assert!(
            final_names.contains(visible),
            "{visible} should remain visible without a file-environment provider"
        );
    }
    let deferred = "agent_fanout";
    assert!(
        !final_names.contains(deferred),
        "{deferred} should be activated only when its workflow is needed"
    );
    for hidden in ["bash", "read_file", "write_file", "git"] {
        assert!(
            !final_names.contains(hidden),
            "{hidden} must be hidden until an execution provider binding exists"
        );
    }
}

#[test]
fn always_load_schemas_are_sorted_alphabetically_for_cache_stability() {
    let cfg = ToolSurfaceConfig::default();
    let surface = ToolSurface::build(catalog_schemas(), &cfg, &[]);
    let names = names(&surface.always_load_schemas());
    let mut sorted = names.clone();
    sorted.sort();
    assert_eq!(names, sorted, "always_load must be sorted alphabetically");
}

#[test]
fn surface_snapshot_exposes_visible_tools_and_tier_counts() {
    let cfg = ToolSurfaceConfig::default();
    let surface = ToolSurface::build(catalog_schemas(), &cfg, &[]);
    let snapshot = surface.snapshot();
    let always_load = names(&surface.always_load_schemas());

    assert_eq!(snapshot.visible_tools, always_load);
    assert_eq!(
        snapshot.tier_counts.always_load as usize,
        snapshot.visible_tools.len()
    );
    assert_eq!(snapshot.tier_counts.deferred_active, 0);
    assert_eq!(
        snapshot.tier_counts.deferred_available as usize,
        surface.deferred().len()
    );
}

// ── 2. Config additions ─────────────────────────────────────────────────────

#[test]
fn config_always_load_tools_additive_appends_to_defaults() {
    let cfg = ToolSurfaceConfig {
        pinned_tools: vec!["web_search".into(), "memory".into()],
    };
    let surface = ToolSurface::build(catalog_schemas(), &cfg, &[]);

    let always_load = names(&surface.always_load_schemas());
    assert!(always_load.iter().any(|n| n == "web_search"));
    assert!(always_load.iter().any(|n| n == "memory"));
    // Defaults still there
    assert!(always_load.iter().any(|n| n == "bash"));
    assert!(always_load.iter().any(|n| n == "tool_search"));
}

#[test]
fn config_can_defer_a_default_and_repin_it_in_declaration_order() {
    let cfg = ToolSurfaceConfig {
        pinned_tools: vec![
            "-grep".into(),
            "web_search".into(),
            "grep".into(),
            "-bash".into(),
        ],
    };
    let surface = ToolSurface::build(catalog_schemas(), &cfg, &[]);
    let always_load = names(&surface.always_load_schemas());
    let deferred: std::collections::BTreeSet<&str> = surface
        .deferred()
        .iter()
        .map(|entry| entry.name.as_str())
        .collect();

    assert!(always_load.contains(&"grep".to_string()));
    assert!(always_load.contains(&"web_search".to_string()));
    assert!(!always_load.contains(&"bash".to_string()));
    assert!(deferred.contains("bash"));
}

#[test]
fn config_cannot_defer_the_deferred_activation_protocol_floor() {
    let cfg = ToolSurfaceConfig {
        pinned_tools: vec!["-tool_search".into(), "-bash".into()],
    };
    let surface = ToolSurface::build(catalog_schemas(), &cfg, &[]);
    let always_load = names(&surface.always_load_schemas());
    let deferred: std::collections::BTreeSet<&str> = surface
        .deferred()
        .iter()
        .map(|entry| entry.name.as_str())
        .collect();

    assert!(always_load.contains(&"tool_search".to_string()));
    assert!(!deferred.contains("tool_search"));
    assert!(!always_load.contains(&"bash".to_string()));
    assert!(deferred.contains("bash"));
}

#[test]
fn config_always_load_tools_unknown_name_does_not_remove_defaults() {
    let cfg = ToolSurfaceConfig {
        pinned_tools: vec!["not_a_real_tool".into()],
    };
    let surface = ToolSurface::build(catalog_schemas(), &cfg, &[]);

    let always_load = names(&surface.always_load_schemas());
    assert!(
        always_load.iter().any(|n| n == "grep"),
        "unknown always_load_tools entries must not remove default always_load tools: {always_load:?}"
    );
    assert!(
        !surface.deferred().iter().any(|e| e.name == "grep"),
        "default always_load grep must not also land in deferred"
    );
}

#[test]
fn empty_and_malformed_config_entries_are_ignored_not_panic() {
    // Footguns the user might type by accident: empty strings, malformed
    // unknown names, and surrounding whitespace. They must not panic or change
    // defaults.
    let cfg = ToolSurfaceConfig {
        pinned_tools: vec![
            "".into(),
            "-".into(),
            "--foo".into(),
            "  ".into(),
            " web_search".into(),
        ],
    };
    let surface = ToolSurface::build(catalog_schemas(), &cfg, &[]);
    let always_load = names(&surface.always_load_schemas());
    assert!(!always_load.iter().any(|n| n == "foo"));
    assert!(always_load.iter().any(|n| n == "web_search"));
    assert!(
        !always_load.iter().any(|n| n == " web_search"),
        "stored tool names must stay canonical"
    );
    // Defaults survive all this malformed input.
    assert!(always_load.iter().any(|n| n == "grep"));
    assert!(always_load.iter().any(|n| n == "bash"));
    assert!(always_load.iter().any(|n| n == "tool_search"));
}

#[test]
fn unknown_tool_name_in_config_is_ignored_not_panic() {
    let cfg = ToolSurfaceConfig {
        pinned_tools: vec![
            "not_a_real_tool".into(),
            "-also_not_real".into(),
            "git".into(),
            "github".into(),
        ],
    };
    // Should not panic; unknown names simply do nothing.
    let surface = ToolSurface::build(catalog_schemas(), &cfg, &[]);
    let always_load = names(&surface.always_load_schemas());
    for name in ["not_a_real_tool", "git", "github"] {
        assert!(!always_load.iter().any(|n| n == name));
        assert!(!surface.deferred().iter().any(|entry| entry.name == name));
    }
    assert!(always_load.iter().any(|n| n == "grep"));
    // Defaults preserved.
    assert!(always_load.iter().any(|n| n == "bash"));
}

// ── 3. Deferred manifest ────────────────────────────────────────────────────

#[test]
fn surface_partitions_static_tools_and_excludes_request_scoped_tools() {
    let cfg = ToolSurfaceConfig::default();
    let schemas = catalog_schemas();
    let schema_names = names(&schemas);
    let surface = ToolSurface::build(schemas, &cfg, &[]);

    let always_load: std::collections::HashSet<String> =
        names(&surface.always_load_schemas()).into_iter().collect();
    let deferred: std::collections::HashSet<String> =
        surface.deferred().iter().map(|e| e.name.clone()).collect();
    let registry = astra_runtime_env::ToolRegistry::builtins();

    // Static tools partition into always-load or deferred. Request-scoped
    // tools are deliberately absent until the owning capability is validated.
    for tool_name in schema_names {
        let in_always_load = always_load.contains(&tool_name);
        let in_deferred = deferred.contains(&tool_name);
        let request_scoped = registry.get(&tool_name).is_some_and(|spec| {
            spec.load_policy == astra_runtime_env::ToolLoadPolicy::RequestScoped
        });
        assert!(
            usize::from(in_always_load) + usize::from(in_deferred) + usize::from(request_scoped)
                == 1,
            "{} must be in exactly one of {{always_load, deferred, request_scoped}}; always_load={in_always_load} deferred={in_deferred} request_scoped={request_scoped}",
            tool_name
        );
    }
}

#[test]
fn observation_recovery_is_eager_and_reflection_can_be_pinned() {
    let cfg = ToolSurfaceConfig::default();
    let surface = ToolSurface::build(catalog_schemas(), &cfg, &[]);

    let always_load: std::collections::HashSet<String> =
        names(&surface.always_load_schemas()).into_iter().collect();
    let deferred: std::collections::HashSet<String> = surface
        .deferred()
        .iter()
        .map(|entry| entry.name.clone())
        .collect();

    assert!(always_load.contains("introspect"));
    assert!(!deferred.contains("introspect"));
    assert!(!always_load.contains("reflect"));
    assert!(deferred.contains("reflect"));

    let introspect = surface
        .always_load_schemas()
        .into_iter()
        .find(|schema| schema["function"]["name"] == "introspect")
        .expect("introspect recovery schema must be eager");
    let properties = &introspect["function"]["parameters"]["properties"];
    let hint = introspect["function"]["description"].as_str().unwrap();
    assert!(hint.contains("facet=recent") && hint.contains("run_id"));
    assert!(
        properties["facet"]["enum"]
            .as_array()
            .unwrap()
            .contains(&json!("recent"))
    );
    assert_eq!(
        properties["explain"]["properties"]["target"]["enum"],
        serde_json::json!(["previous", "run"])
    );
    assert_eq!(
        properties["explain"]["properties"]["run_id"]["type"],
        "string"
    );
    for field in ["question", "artifact"] {
        assert_eq!(properties[field]["type"], "string");
    }
    let find = properties["find"]["description"].as_str().unwrap();
    assert!(find.contains("tool-result") || find.contains("Tool-result"));
    assert!(find.contains("context-history"));
    for field in ["explain", "artifact", "find", "offset", "max_bytes"] {
        assert!(
            properties.get(field).is_some(),
            "eager introspect schema must expose artifact recovery field {field}"
        );
    }

    let pinned = ToolSurface::build(
        catalog_schemas(),
        &ToolSurfaceConfig {
            pinned_tools: vec!["reflect".into()],
        },
        &[],
    );
    let reflect = pinned
        .always_load_schemas()
        .into_iter()
        .find(|schema| schema["function"]["name"] == "reflect")
        .expect("pinned reflect observation schema must be eager");
    let description = reflect["function"]["description"].as_str().unwrap();
    assert!(description.contains("Session history"));
    assert!(description.contains("Exact run: Explain"));
    let reflect_properties = reflect["function"]["parameters"]["properties"]
        .as_object()
        .expect("resident reflect properties");
    assert_eq!(
        reflect_properties.keys().collect::<Vec<_>>(),
        vec!["question"]
    );

    let manifest = surface
        .deferred_manifest_with_context_window(Some(200_000))
        .expect("default surface should still have other deferred tools");
    assert!(!manifest.names.iter().any(|name| name == "introspect"));
    assert!(manifest.names.iter().any(|name| name == "reflect"));
}

#[test]
fn artifact_recovery_shape_survives_aggressive_pressure() {
    let surface = ToolSurface::build(catalog_schemas(), &ToolSurfaceConfig::default(), &[]);
    let introspect = surface
        .always_load_schemas()
        .into_iter()
        .find(|schema| schema["function"]["name"] == "introspect")
        .expect("introspect recovery schema must be eager");
    let pressured = astra_turn_core::tool_schema_prune::prune_tool_schemas(
        std::slice::from_ref(&introspect),
        astra_turn_core::compaction_types::CompactionTier::AggressivePrune,
    );

    let original_parameters = introspect["function"]["parameters"]
        .as_object()
        .expect("introspect parameters must be an object");
    let pressured_parameters = pressured[0]["function"]["parameters"]
        .as_object()
        .expect("pressured introspect parameters must remain an object");
    let original_properties = original_parameters["properties"]
        .as_object()
        .expect("introspect properties must be an object");
    let pressured_properties = pressured_parameters["properties"]
        .as_object()
        .expect("pressured introspect properties must remain an object");

    assert_eq!(
        original_properties.keys().collect::<Vec<_>>(),
        pressured_properties.keys().collect::<Vec<_>>(),
        "pressure must not remove any admitted introspect parameter"
    );
    for (name, original) in original_properties {
        let mut expected = original.clone();
        if let Some(property) = expected.as_object_mut() {
            property.remove("description");
        }
        assert_eq!(
            pressured_properties.get(name),
            Some(&expected),
            "pressure may remove only the description annotation from `{name}`"
        );
    }

    let mut original_shape = original_parameters.clone();
    let mut pressured_shape = pressured_parameters.clone();
    original_shape.remove("properties");
    pressured_shape.remove("properties");
    assert_eq!(
        original_shape, pressured_shape,
        "pressure must preserve parameter-level schema constraints"
    );
}

#[test]
fn deferred_catalog_excludes_catalog_tools_that_are_visible() {
    let cfg = ToolSurfaceConfig::default();
    let visible = std::collections::HashSet::from([
        "enter_plan_mode".to_string(),
        "exit_plan_mode".to_string(),
    ]);

    let surface = ToolSurface::build_excluding_visible(catalog_schemas(), &cfg, &[], &visible);
    let deferred: std::collections::HashSet<String> = surface
        .deferred()
        .iter()
        .map(|entry| entry.name.clone())
        .collect();

    assert!(
        !deferred.is_empty(),
        "deferred set should be non-empty even when some tools are visible"
    );
    assert!(
        deferred.is_disjoint(&visible),
        "visible tools must not also appear in deferred; visible={visible:?} deferred={deferred:?}"
    );
}

#[test]
fn visible_plugin_is_filtered_even_when_mixed_into_catalog_pool() {
    let cfg = ToolSurfaceConfig::default();
    let plugin = plugin_schema("mcp__weather", "Get weather for a city.");
    let mut mixed_catalog = catalog_schemas();
    mixed_catalog.push(plugin.clone());
    let visible = std::collections::HashSet::from(["mcp__weather".to_string()]);

    let surface = ToolSurface::build_excluding_visible(mixed_catalog, &cfg, &[plugin], &visible);

    assert!(
        !surface
            .deferred()
            .iter()
            .any(|entry| entry.name == "mcp__weather"),
        "visible plugin schemas must not also remain activatable in deferred"
    );
}

#[test]
fn non_visible_plugin_is_deferred_once_when_mixed_into_catalog_pool() {
    let cfg = ToolSurfaceConfig::default();
    let plugin = plugin_schema("mcp__weather", "Get weather for a city.");
    let mut mixed_catalog = catalog_schemas();
    mixed_catalog.push(plugin.clone());
    let visible = std::collections::HashSet::new();

    let surface = ToolSurface::build_excluding_visible(mixed_catalog, &cfg, &[plugin], &visible);
    let count = surface
        .deferred()
        .iter()
        .filter(|entry| entry.name == "mcp__weather")
        .count();

    assert_eq!(
        count, 1,
        "plugin schemas should be represented by the dynamic plugin pool, not duplicated through mixed catalog input"
    );
}

#[test]
fn deferred_manifest_is_atomic_text_budget_and_names() {
    let cfg = ToolSurfaceConfig::default();
    let surface = ToolSurface::build(catalog_schemas(), &cfg, &[]);

    let manifest = surface
        .deferred_manifest_with_context_window(Some(200_000))
        .expect("default surface should have deferred tools");

    assert!(manifest.text.contains("<deferred-tools>"));
    assert_eq!(
        manifest.context_window,
        crate::prompts::DEFAULT_CONTEXT_WINDOW_TOKENS
    );
    assert_eq!(
        manifest.names,
        surface
            .deferred()
            .iter()
            .map(|entry| entry.name.clone())
            .collect::<Vec<_>>(),
        "producer must expose the exact names rendered in the deferred prompt block"
    );
    assert!(
        manifest.omitted_names.is_empty(),
        "full-budget manifest must not report omitted deferred tools"
    );
}

#[test]
fn deferred_manifest_names_follow_rendered_budget_subset() {
    let cfg = ToolSurfaceConfig::default();
    let schemas: Vec<Value> = (0..200)
        .map(|idx| {
            json!({
                "type": "function",
                "function": {
                    "name": format!("tool_{idx:03}"),
                    "description": "A deliberately verbose deferred tool description that makes the rendered listing hit the small-model budget quickly.",
                    "parameters": {"type": "object", "properties": {}}
                }
            })
        })
        .collect();
    let surface = ToolSurface::build(schemas, &cfg, &[]);

    let manifest = surface
        .deferred_manifest_with_context_window(Some(16_000))
        .expect("large deferred surface should render a budgeted subset");
    let all_deferred_names: Vec<String> = surface
        .deferred()
        .iter()
        .map(|entry| entry.name.clone())
        .collect();

    assert!(
        manifest.names.len() < all_deferred_names.len(),
        "test requires budget omission; rendered={} total={}",
        manifest.names.len(),
        all_deferred_names.len()
    );
    for name in &manifest.names {
        assert!(
            manifest.text.contains(&format!("\n{name}\n")),
            "manifest exposed {name}, but the prompt block did not render that name: {}",
            manifest.text
        );
    }
    let omitted = all_deferred_names
        .iter()
        .find(|name| !manifest.names.contains(name))
        .expect("budgeted manifest should omit at least one name");
    let expected_omitted: Vec<_> = all_deferred_names
        .iter()
        .filter(|name| !manifest.names.contains(name))
        .cloned()
        .collect();
    assert_eq!(
        manifest.omitted_names, expected_omitted,
        "manifest must expose every deferred tool omitted by the rendered budget"
    );
    assert!(
        !manifest.text.contains(&format!("\n{omitted}\n")),
        "test setup expected {omitted} to be omitted from rendered prompt"
    );
    assert!(
        !manifest.text.contains("<tool>")
            && !manifest.text.contains("<name>")
            && !manifest.text.contains("<description>"),
        "deferred manifest must be a pure name list, not schema-like XML: {}",
        manifest.text
    );
}

#[test]
fn custom_type_is_rejected_while_missing_type_function_shorthand_can_be_always_load() {
    let cfg = ToolSurfaceConfig {
        pinned_tools: vec!["missing_type".to_string(), "custom_shape".to_string()],
    };
    let surface = ToolSurface::build(
        vec![
            plugin_schema("valid_tool", "A valid deferred tool."),
            json!({"function": {"name": "missing_type", "description": "bad"}}),
            json!({"type": "custom", "function": {"name": "custom_shape", "description": "bad"}}),
        ],
        &cfg,
        &[],
    );

    assert!(names(&surface.always_load_schemas()).contains(&"missing_type".to_string()));
    assert!(!names(&surface.always_load_schemas()).contains(&"custom_shape".to_string()));
    assert_eq!(
        surface
            .deferred()
            .iter()
            .map(|entry| entry.name.as_str())
            .collect::<Vec<_>>(),
        vec!["valid_tool"]
    );
}

#[test]
fn deferred_manifest_is_absent_when_every_tool_is_visible() {
    let cfg = ToolSurfaceConfig::default();
    let visible: std::collections::HashSet<String> = catalog_schemas()
        .iter()
        .filter_map(|schema| {
            schema
                .get("function")
                .and_then(|function| function.get("name"))
                .and_then(serde_json::Value::as_str)
                .map(ToString::to_string)
        })
        .collect();
    let surface = ToolSurface::build_excluding_visible(catalog_schemas(), &cfg, &[], &visible);

    assert!(
        surface.deferred().is_empty(),
        "all visible tools must be removed from deferred"
    );
    assert!(
        surface
            .deferred_manifest_with_context_window(Some(200_000))
            .is_none(),
        "no deferred prompt block should be rendered when every tool is already visible"
    );
}

#[test]
fn deferred_entries_are_name_plus_short_desc_capped() {
    let cfg = ToolSurfaceConfig {
        pinned_tools: vec!["-memory".into()],
    };
    let surface = ToolSurface::build(catalog_schemas(), &cfg, &[]);

    for entry in surface.deferred() {
        assert!(!entry.name.is_empty(), "deferred entry must have a name");
        assert!(
            entry.short_desc.chars().count() <= 180,
            "short_desc for {} exceeds 180 chars: {} chars",
            entry.name,
            entry.short_desc.chars().count()
        );
    }
    let memory = surface
        .deferred()
        .iter()
        .find(|entry| entry.name == "memory")
        .unwrap();
    assert!(memory.short_desc.contains("preferences"));
    assert!(memory.short_desc.contains("secrets"));
}

#[test]
fn deferred_entries_have_no_schema_or_parameters() {
    // Structural test: DeferredEntry is name + short_desc only. Serializing
    // it must not include a `parameters` field. This guards against drift
    // where someone adds schema to the entry and bloats the prompt.
    let entry = DeferredEntry {
        name: "x".into(),
        short_desc: "y".into(),
    };
    let as_json = serde_json::to_value(&entry).expect("serializable");
    assert!(
        as_json.get("parameters").is_none(),
        "DeferredEntry must not carry parameters; got {as_json}"
    );
}

#[test]
fn deferred_list_is_sorted_alphabetically() {
    let cfg = ToolSurfaceConfig::default();
    let surface = ToolSurface::build(catalog_schemas(), &cfg, &[]);
    let names: Vec<&str> = surface.deferred().iter().map(|e| e.name.as_str()).collect();
    let mut sorted = names.clone();
    sorted.sort();
    assert_eq!(
        names, sorted,
        "deferred list must be sorted for cache stability"
    );
}

// ── 4. Byte stability (cache invariant) ─────────────────────────────────────

#[test]
fn tools_array_is_byte_stable_across_two_builds() {
    let cfg = ToolSurfaceConfig::default();
    let a = ToolSurface::build(catalog_schemas(), &cfg, &[]);
    let b = ToolSurface::build(catalog_schemas(), &cfg, &[]);
    let bytes_a = serde_json::to_vec(&a.always_load_schemas()).expect("json");
    let bytes_b = serde_json::to_vec(&b.always_load_schemas()).expect("json");
    assert_eq!(bytes_a, bytes_b, "always_load tools[] must be byte-stable");
}

#[test]
fn tools_array_byte_stable_when_plugin_registered_as_deferred() {
    let cfg = ToolSurfaceConfig::default();
    let baseline = ToolSurface::build(catalog_schemas(), &cfg, &[]);

    let plugin = vec![plugin_schema("mcp__weather", "Get weather for a city")];
    let with_plugin = ToolSurface::build(catalog_schemas(), &cfg, &plugin);

    let bytes_baseline = serde_json::to_vec(&baseline.always_load_schemas()).expect("json");
    let bytes_with = serde_json::to_vec(&with_plugin.always_load_schemas()).expect("json");
    assert_eq!(
        bytes_baseline, bytes_with,
        "registering a plugin must NOT perturb always_load tools[] bytes — plugin goes to deferred"
    );
    assert!(
        with_plugin
            .deferred()
            .iter()
            .any(|e| e.name == "mcp__weather"),
        "plugin must appear in deferred list"
    );
}

#[test]
fn plugin_is_not_auto_always_load() {
    // Corollary of the previous test: plugins default to deferred even if
    // they'd fit in the always_load budget. User must opt-in via config.
    let cfg = ToolSurfaceConfig::default();
    let plugin = vec![plugin_schema("mcp__db", "Query the internal DB")];
    let surface = ToolSurface::build(catalog_schemas(), &cfg, &plugin);
    assert!(
        !names(&surface.always_load_schemas())
            .iter()
            .any(|n| n == "mcp__db"),
        "plugin must NOT be auto-always_load"
    );
}

#[test]
fn deferred_entries_are_sorted_alphabetically() {
    // BTreeMap iteration guarantees alphabetical order during build,
    // but asserting this confirms it doesn't regress.
    let cfg = ToolSurfaceConfig::default();
    let surface = ToolSurface::build(catalog_schemas(), &cfg, &[]);
    let deferred_names: Vec<&str> = surface
        .deferred()
        .iter()
        .map(|entry| entry.name.as_str())
        .collect();
    let mut sorted = deferred_names.clone();
    sorted.sort();
    assert_eq!(
        deferred_names, sorted,
        "deferred entries must be sorted alphabetically for cache stability"
    );
}

#[test]
fn always_load_schemas_are_sorted_alphabetically() {
    let cfg = ToolSurfaceConfig::default();
    let surface = ToolSurface::build(catalog_schemas(), &cfg, &[]);
    let always_load_names = names(&surface.always_load_schemas());
    let mut sorted: Vec<String> = always_load_names.clone().into_iter().collect();
    sorted.sort();
    assert_eq!(
        Vec::from_iter(always_load_names),
        sorted,
        "always_load schemas must be sorted alphabetically for cache stability"
    );
}

// ── 5. cache_control placement ──────────────────────────────────────────────

#[test]
fn cache_control_sits_on_last_always_load_tool_schema() {
    use crate::turn::prompt_cache::{
        PromptCacheConfig, annotate_tool_schemas_for_caching_with_always_load,
    };
    let cfg = ToolSurfaceConfig::default();
    let surface = ToolSurface::build(catalog_schemas(), &cfg, &[]);
    let mut tools = surface.always_load_schemas();
    let always_load_names = surface.always_load_names().into_iter().collect();
    let cache_cfg = PromptCacheConfig {
        cache_enabled: true,
        is_anthropic: true,
        cache_ttl: None,
    };
    annotate_tool_schemas_for_caching_with_always_load(&mut tools, &cache_cfg, &always_load_names);

    let last = tools.last().expect("non-empty");
    assert!(
        last.get("cache_control").is_some(),
        "last always_load tool must carry cache_control; got {}",
        serde_json::to_string(last).unwrap()
    );
    // And no other tool should.
    for t in &tools[..tools.len() - 1] {
        assert!(
            t.get("cache_control").is_none(),
            "only the last always_load tool should carry cache_control"
        );
    }
}
