//! Tool search over available tool schemas.
//!
//! Takes a set of tool schemas and an explicit selection, returning compact
//! activation metadata. Natural-language intent resolution belongs to the
//! model that sees the deferred catalog; this module never guesses intent
//! from overlapping description text.

use std::collections::HashSet;

use astra_core::tool_offer::is_mcp_namespaced_tool_name;
use astra_turn_types::STABLE_TOOL_ALIAS_SCHEMA_KEY;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const SELECTION_GUIDANCE: &str = r#"Use {"names":["NAME"]} with exact listed names. Call visible tools directly for ordinary arguments. If nothing fits, use an available alternative or explain the limitation."#;

const SELECT_DESCRIPTION_MAX_CHARS: usize = 220;
/// Keep batches small. A single tool can use the full descriptor budget
/// when splitting the selection would not help. Never activate partial JSON.
pub const MAX_SELECTION_NAMES: usize = 8;
pub const MAX_SELECTION_RESULT_BYTES: usize = 64 * 1024;
const MAX_BATCH_RESULT_BYTES: usize = 16_000;

pub fn selection_result_budget(result: &Value) -> usize {
    if result["names"]
        .as_array()
        .is_some_and(|names| names.len() == 1)
        && result["matches"]
            .as_array()
            .is_some_and(|matches| matches.len() == 1)
    {
        MAX_SELECTION_RESULT_BYTES
    } else {
        MAX_BATCH_RESULT_BYTES
    }
}

pub(crate) fn selection_guidance(args: &Value) -> String {
    if args["names"]
        .as_array()
        .is_some_and(|names| names.len() > MAX_SELECTION_NAMES)
    {
        format!(
            "Select at most {MAX_SELECTION_NAMES} tool names per call. Split the list into smaller groups."
        )
    } else {
        SELECTION_GUIDANCE.into()
    }
}

const TOOL_RESULT_STATUS_COMPLETED: &str = "completed";
const TOOL_RESULT_STATUS_FAILED: &str = "failed";

/// Activate available tool schemas by explicit name.
///
/// The `schemas` parameter should be a slice of tool schema JSON values,
/// each with a `function.name` and `function.description` field.
pub fn tool_search(schemas: &[Value], args: &Value) -> String {
    tool_search_result(schemas, args).output
}

/// Only a complete selection can become activation evidence. Decide the
/// outcome here so callers never have to reparse the serialized contract.
pub fn tool_search_result(schemas: &[Value], args: &Value) -> crate::ToolResult {
    let Some(requested) = selected_tool_names(args) else {
        return crate::ToolResult::error(tool_search_error(&selection_guidance(args)).to_string());
    };
    let valid_schemas: Vec<&Value> = schemas
        .iter()
        .filter(|schema| tool_schema_name(schema).is_some())
        .collect();

    let mut found = Vec::new();
    let mut resolved = Vec::new();
    let mut missing = Vec::new();
    let mut ambiguous = Vec::new();

    for &name in &requested {
        match resolve_select_tool(&valid_schemas, name) {
            SelectResolution::Found {
                schema: tool,
                canonical_name,
                matched_by,
            } => {
                if resolved.contains(&canonical_name) {
                    continue;
                }
                let Some(mut entry) = tool_selection_contract(tool) else {
                    missing.push(name);
                    continue;
                };
                // This addresses the exact compact contract the model saw,
                // not hidden provider metadata. Runtime admission still
                // independently re-resolves the current provider binding.
                let selection_digest = tool_selection_contract_digest(&entry);
                entry["schema_digest"] = Value::String(selection_digest);
                if let Some(matched_by) = matched_by {
                    entry["requested"] = json!(name);
                    entry["matched_by"] = json!(matched_by);
                }
                resolved.push(canonical_name);
                found.push(entry);
            }
            SelectResolution::Ambiguous { candidates } => {
                ambiguous.push(json!({
                    "requested": name,
                    "candidates": candidates,
                }));
                missing.push(name);
            }
            SelectResolution::Missing => {
                missing.push(name);
            }
        }
    }

    let outcome = if valid_schemas.is_empty() {
        "empty_surface"
    } else if missing.is_empty() {
        "ok"
    } else if found.is_empty() {
        "not_found"
    } else {
        "partial"
    };
    let mut result = json!({
        "mode": "select",
        "status": TOOL_RESULT_STATUS_COMPLETED,
        "selection_status": outcome,
        "names": requested,
        "resolved": resolved,
        "matches": found,
        "missing": missing,
        "ambiguous": ambiguous,
        "total_tools": valid_schemas.len()
    });
    if !missing.is_empty() {
        // This catalog only establishes activation. A missing name can
        // already be callable directly on the current provider surface.
        result["message"] = json!(
            "Missing names were not selected. Call tools already in tools[] directly. Other missing names cannot be activated here."
        );
    }
    if !found.is_empty() {
        result["invocation"] = json!(
            "Use invoke_tool with name=matches[].name and arguments for that tool. Direct calls still use the current tools[] schema."
        );
    }
    let output = result.to_string();
    if output.len() <= selection_result_budget(&result) {
        return crate::ToolResult::text(output).with_source_bounded_model_projection();
    }
    let guidance = if requested.len() > 1 {
        "Selection is too large to deliver intact. Select smaller groups or one tool at a time."
    } else {
        "This tool's selection is too large to deliver intact and is unavailable. Use another tool or explain the limitation."
    };
    crate::ToolResult::error(tool_search_error(guidance).to_string())
}

pub fn selection_presentation_failure() -> crate::ToolResult {
    crate::ToolResult::error(
        tool_search_error(
            "Selection could not be delivered intact. No tools loaded. Use another tool or explain the limitation.",
        )
        .to_string(),
    )
}

pub use astra_core::tool_schema::tool_schema_name;

/// Compact structural contract returned to a model after a named selection.
///
/// This is deliberately reusable by execution admission: the selected digest
/// and the later current-surface digest must be derived from one projection,
/// rather than two similar-but-drifting serializers.
#[must_use]
pub fn tool_selection_contract(schema: &Value) -> Option<Value> {
    let function = schema.get("function")?;
    let name = function.get("name")?.as_str()?;
    let description = discovery_description(function);
    let (description, description_truncated) =
        compact_description(description, SELECT_DESCRIPTION_MAX_CHARS);
    let mut contract = json!({
        "name": name,
        "description": description,
        "description_truncated": description_truncated,
    });
    if let Some(parameters) = function.get("parameters")
        && let Some(object) = contract.as_object_mut()
    {
        object.insert(
            "parameters".to_string(),
            compact_select_parameters(parameters),
        );
    }
    Some(contract)
}

/// Stable content address for one compact selection contract.
///
/// The digest addresses the full executable input schema and canonical name.
/// Presentation text, truncation and directory refreshes do not revoke a
/// selected unchanged contract. Provider binding and capability authority are deliberately
/// excluded and must be revalidated at execution time.
#[must_use]
pub fn tool_selection_contract_digest(selection: &Value) -> String {
    let executable = json!({"name": selection.get("name"), "parameters": selection.get("parameters").map(astra_turn_types::executable_schema)});
    let canonical = astra_core::canonical_json_string(&executable);
    format!("sha256:{:x}", Sha256::digest(canonical.as_bytes()))
}

fn selection_name(value: &Value) -> Option<&str> {
    let name = value.as_str()?.trim();
    (!name.is_empty() && !name.contains(|c: char| c.is_whitespace() || c.is_control() || c == ','))
        .then_some(name)
}

/// Validate the original array before any capability source is contacted.
/// Every spelling matters for case-sensitive source keys.
pub fn validated_selection_names(args: &Value) -> Option<Vec<&str>> {
    let names = args.get("names")?.as_array()?;
    if names.is_empty() || names.len() > MAX_SELECTION_NAMES {
        return None;
    }
    names.iter().map(selection_name).collect()
}

/// Preserve the first spelling and order, including case-distinct MCP names.
pub fn selected_tool_names(args: &Value) -> Option<Vec<&str>> {
    let mut names = validated_selection_names(args)?;
    if names.len() > 1 {
        let mut seen = HashSet::new();
        names.retain(|&name| {
            let mcp = is_mcp_namespaced_tool_name(name);
            let key = if mcp {
                name.to_owned()
            } else {
                name.to_ascii_lowercase()
            };
            seen.insert((mcp, key))
        });
    }
    Some(names)
}

fn compact_description(description: &str, max_chars: usize) -> (String, bool) {
    let mut iter = description.chars();
    let compact: String = iter.by_ref().take(max_chars).collect();
    let truncated = iter.next().is_some();
    if truncated {
        (format!("{compact}..."), true)
    } else {
        (description.to_string(), false)
    }
}

/// Return producer-owned discovery metadata when a schema supplies it.
///
/// Tool descriptions optimize for full invocation guidance and may be much
/// longer than a deferred/search surface can safely retain. A generic schema
/// extension lets every producer publish a compact, load-bearing summary
/// without consumers guessing which clauses matter from prose or tool names.
fn discovery_description(function: &Value) -> &str {
    function
        .get("parameters")
        .and_then(|parameters| parameters.get("x-astra-discovery-summary"))
        .and_then(Value::as_str)
        .or_else(|| function.get("description").and_then(Value::as_str))
        .unwrap_or("")
}

fn tool_search_error(message: &str) -> Value {
    json!({
        "mode": "error",
        "status": TOOL_RESULT_STATUS_FAILED,
        "error": message,
    })
}

enum SelectResolution<'a> {
    Found {
        schema: &'a Value,
        canonical_name: &'a str,
        matched_by: Option<&'static str>,
    },
    Ambiguous {
        candidates: Vec<String>,
    },
    Missing,
}

pub fn selection_names_equal(first: &str, second: &str) -> bool {
    if is_mcp_namespaced_tool_name(first) || is_mcp_namespaced_tool_name(second) {
        first == second
    } else {
        first.eq_ignore_ascii_case(second)
    }
}

fn resolve_select_tool<'a>(schemas: &'a [&'a Value], requested: &str) -> SelectResolution<'a> {
    if let Some(schema) = schemas.iter().copied().find(|schema| {
        tool_schema_name(schema).is_some_and(|name| selection_names_equal(name, requested))
    }) {
        return SelectResolution::Found {
            schema,
            canonical_name: tool_schema_name(schema).expect("valid schema has name"),
            matched_by: None,
        };
    }

    // Only provider-declared aliases can expand to a different identifier.
    // A prefix can start matching a different tool as the catalog changes.
    let mut matches: Vec<(&'a Value, &'a str)> = schemas
        .iter()
        .copied()
        .filter_map(|schema| {
            let function = schema.get("function")?;
            let name = function.get("name")?.as_str()?;
            let stable_alias = function.get(STABLE_TOOL_ALIAS_SCHEMA_KEY)?.as_str()?;
            stable_alias
                .eq_ignore_ascii_case(requested)
                .then_some((schema, name))
        })
        .collect();
    matches.sort_by_key(|(_, name)| *name);
    match matches.as_slice() {
        [(schema, name)] => SelectResolution::Found {
            schema,
            canonical_name: name,
            matched_by: Some("stable_alias"),
        },
        [] => SelectResolution::Missing,
        matches => SelectResolution::Ambiguous {
            candidates: matches
                .iter()
                .map(|(_, name)| (*name).to_string())
                .collect(),
        },
    }
}

fn compact_select_parameters(params: &Value) -> Value {
    let action_contract = params
        .as_object()
        .and_then(crate::schemas::action_contract_description);
    let mut compact = params.clone();
    // The tool-level summary is already returned beside parameters. Nested
    // producers may use the same annotation for load-bearing parameter choices.
    if let Some(object) = compact.as_object_mut() {
        object.remove("x-astra-discovery-summary");
    }
    compact_parameter_descriptions(&mut compact, false);
    // Keep the load-bearing conditional fields after removing internal
    // producer annotations.  This stays a single compact description rather
    // than reintroducing the full schema prose or a provider-specific union.
    if let Some(action_contract) = action_contract
        && let Some(object) = compact.as_object_mut()
    {
        object.insert("description".to_string(), Value::String(action_contract));
    }
    compact
}

/// Compact a canonical parameter schema, retaining producer-owned guidance.
/// Consumes the summary annotation instead of storing it twice. Resident schemas
/// retain other internal annotations; selected schemas remove them for the model.
pub fn compact_parameter_descriptions(value: &mut Value, retain_internal_metadata: bool) {
    astra_turn_types::visit_schema_objects(value, &mut |map| {
        map.remove("description");
        if let Some(Value::String(summary)) = map.remove("x-astra-discovery-summary") {
            map.insert("description".to_string(), Value::String(summary));
        }
        if !retain_internal_metadata {
            map.retain(|key, _| !key.starts_with("x-astra-"));
        }
    });
}

#[cfg(test)]
mod tests {
    use super::{tool_search, tool_selection_contract_digest};
    use serde_json::{Value, json};

    fn sample_schemas() -> Vec<Value> {
        vec![
            json!({
                "type": "function",
                "function": {
                    "name": "read_file",
                    "description": "Read file contents from the workspace"
                }
            }),
            json!({
                "type": "function",
                "function": {
                    "name": "write_file",
                    "description": "Write content to a file in the workspace"
                }
            }),
            json!({
                "type": "function",
                "function": {
                    "name": "bash",
                    "description": "Execute a bash command"
                }
            }),
            json!({
                "type": "function",
                "function": {
                    "name": "github",
                    "description": "GitHub operations: list pull requests, inspect PRs, issues, CI status, and repository stats"
                }
            }),
        ]
    }

    fn parse_result(result: &str) -> Value {
        serde_json::from_str(result)
            .unwrap_or_else(|error| panic!("tool_search must return JSON, got {error}: {result}"))
    }

    fn match_names(parsed: &Value) -> Vec<String> {
        parsed["matches"]
            .as_array()
            .unwrap_or_else(|| panic!("matches must be an array in {parsed}"))
            .iter()
            .map(|entry| {
                entry["name"]
                    .as_str()
                    .unwrap_or_else(|| panic!("match entry must have a string name in {entry}"))
                    .to_string()
            })
            .collect()
    }

    fn field_strings(parsed: &Value, field: &str) -> Vec<String> {
        parsed[field]
            .as_array()
            .unwrap_or_else(|| panic!("{field} must be an array in {parsed}"))
            .iter()
            .map(|entry| {
                entry
                    .as_str()
                    .unwrap_or_else(|| panic!("{field} entries must be strings in {parsed}"))
                    .to_string()
            })
            .collect()
    }

    fn strings(names: &[&str]) -> Vec<String> {
        names.iter().map(|name| (*name).to_string()).collect()
    }

    #[test]
    fn malformed_selection_returns_actionable_guidance_without_partial_activation() {
        for args in [
            json!({}),
            json!({"query":"read a file"}),
            json!({"names":"bash"}),
            json!({"names":[]}),
            json!({"names":["bash",null]}),
            json!({"names":["bash"," "]}),
            json!({"names":["read a file"]}),
            json!({"names":["bash,grep"]}),
            json!({"names":["ba\0sh"]}),
        ] {
            let result = super::tool_search_result(&sample_schemas(), &args);
            assert!(result.is_error, "{args}");
            let parsed = parse_result(&result.output);
            assert!(
                parsed["error"]
                    .as_str()
                    .unwrap()
                    .contains(r#"{"names":["NAME"]}"#)
            );
            assert!(parsed.get("matches").is_none());
        }
    }

    #[test]
    fn description_text_cannot_redirect_selection() {
        let schemas = vec![json!({
            "type": "function",
            "function": {
                "name": "agent_fanout",
                "description": "Read files, inspect source, and search the current tool surface"
            }
        })];
        let parsed = parse_result(&tool_search(&schemas, &json!({"query": "read file"})));

        assert_eq!(parsed["mode"], "error");
        assert_eq!(parsed["status"], "failed");
        assert!(parsed.get("matches").is_none());
    }

    #[test]
    fn select_mode_exact_match_returns_compact_schema() {
        let schemas = sample_schemas();

        let result = tool_search(&schemas, &json!({"names":["bash"]}));
        let parsed = parse_result(&result);

        assert_eq!(parsed["mode"].as_str(), Some("select"));
        assert_eq!(field_strings(&parsed, "names"), strings(&["bash"]));
        assert_eq!(field_strings(&parsed, "resolved"), strings(&["bash"]));
        assert!(field_strings(&parsed, "missing").is_empty());
        assert_eq!(match_names(&parsed), strings(&["bash"]));
        let mut selection_contract = parsed["matches"][0].clone();
        selection_contract
            .as_object_mut()
            .expect("match is an object")
            .remove("schema_digest");
        let expected_digest = tool_selection_contract_digest(&selection_contract);
        assert_eq!(
            parsed["matches"][0]["schema_digest"].as_str(),
            Some(expected_digest.as_str()),
            "selection evidence must address the exact compact contract returned to the model"
        );
        assert_eq!(parsed["total_tools"].as_u64(), Some(schemas.len() as u64));
        assert!(
            parsed["matches"][0].get("score").is_none(),
            "select mode must return schema entries, not relevance scores: {parsed}"
        );
        assert!(
            parsed["invocation"]
                .as_str()
                .is_some_and(|guidance| guidance.contains("invoke_tool")
                    && guidance.contains("tools[]")
                    && guidance.contains("matches[].name")),
            "selection must explain the carrier path without changing native tools: {parsed}"
        );
    }

    #[test]
    fn select_mode_reports_missing_names_verbatim() {
        let schemas: Vec<Value> = vec![json!({
            "type": "function",
            "function": {"name": "read_file", "description": "rf"}
        })];

        let result = tool_search(&schemas, &json!({"names":["nonexistent"]}));
        let parsed = parse_result(&result);
        assert_eq!(match_names(&parsed), Vec::<String>::new());
        assert_eq!(field_strings(&parsed, "names"), strings(&["nonexistent"]));
        assert_eq!(field_strings(&parsed, "missing"), strings(&["nonexistent"]));
        assert_eq!(parsed["status"].as_str(), Some("completed"));
        assert_eq!(parsed["selection_status"].as_str(), Some("not_found"));
        assert!(
            parsed["message"]
                .as_str()
                .is_some_and(|message| message.contains("tools[] directly")),
            "{parsed}"
        );
        assert!(
            parsed.get("recovery").is_none(),
            "tool_search must return data, not prompt instructions: {parsed}"
        );

        let result = tool_search(&schemas, &json!({"names":["missing_tool"]}));
        let parsed = parse_result(&result);
        assert_eq!(match_names(&parsed), Vec::<String>::new());
        assert_eq!(
            field_strings(&parsed, "missing"),
            strings(&["missing_tool"])
        );
    }

    #[test]
    fn select_mode_does_not_guess_unknown_tool_names() {
        let schemas = vec![json!({
            "type": "function",
            "function": {"name": "agent", "description": "spawn/list agents", "parameters": {"type":"object"}}
        })];
        let result = tool_search(&schemas, &json!({"names":["agent_spawn"]}));
        let parsed = parse_result(&result);

        assert_eq!(match_names(&parsed), Vec::<String>::new());
        assert_eq!(field_strings(&parsed, "names"), strings(&["agent_spawn"]));
        assert_eq!(field_strings(&parsed, "missing"), strings(&["agent_spawn"]));
    }

    #[test]
    fn local_names_are_case_insensitive() {
        let schemas = sample_schemas();
        let result = tool_search(&schemas, &json!({"names":["BASH"]}));
        let parsed = parse_result(&result);
        assert_eq!(parsed["mode"].as_str(), Some("select"));
        assert_eq!(field_strings(&parsed, "names"), strings(&["BASH"]));
        assert_eq!(match_names(&parsed), strings(&["bash"]));
        assert!(parsed["matches"][0].get("score").is_none());
        assert!(field_strings(&parsed, "missing").is_empty());
    }

    #[test]
    fn prefixes_never_select_a_tool_even_when_the_current_match_is_unique() {
        let schemas = sample_schemas();
        let parsed = parse_result(&tool_search(&schemas, &json!({"names":["git", "read"]})));
        assert_eq!(parsed["selection_status"], "not_found");
        assert_eq!(parsed["missing"], json!(["git", "read"]));
        assert!(match_names(&parsed).is_empty());
        assert!(parsed.get("invocation").is_none());
    }

    #[test]
    fn select_mode_preserves_case_distinct_mcp_aliases() {
        let schemas = [
            json!({"type": "function", "function": {"name": "mcp__catalog__getOrder"}}),
            json!({"type": "function", "function": {"name": "mcp__catalog__getorder"}}),
        ];
        let query = json!({"names":["mcp__catalog__getorder"]});
        assert_eq!(
            match_names(&parse_result(&tool_search(&schemas, &query))),
            strings(&["mcp__catalog__getorder"])
        );
        let both = json!({"names":["mcp__catalog__getOrder", "mcp__catalog__getorder"]});
        assert_eq!(
            field_strings(&parse_result(&tool_search(&schemas, &both)), "resolved"),
            strings(&["mcp__catalog__getOrder", "mcp__catalog__getorder"])
        );
        assert_eq!(
            field_strings(
                &parse_result(&tool_search(&schemas[..1], &query)),
                "missing"
            ),
            strings(&["mcp__catalog__getorder"])
        );
    }

    #[test]
    fn select_mode_resolves_unique_unqualified_mcp_tool_name() {
        let schemas = vec![json!({
            "type": "function",
            "function": {
                "name": "mcp__moi-tools__moi_github_authenticated_user__ch_23f40bed5331",
                "description": "Return the authenticated GitHub user",
                "x-astra-stable-tool-alias": "moi_github_authenticated_user"
            }
        })];
        let parsed = parse_result(&tool_search(
            &schemas,
            &json!({"names":["moi_github_authenticated_user"]}),
        ));

        assert_eq!(parsed["selection_status"].as_str(), Some("ok"));
        assert_eq!(
            field_strings(&parsed, "resolved"),
            strings(&["mcp__moi-tools__moi_github_authenticated_user__ch_23f40bed5331"])
        );
        assert_eq!(
            parsed["matches"][0]["matched_by"].as_str(),
            Some("stable_alias")
        );
        assert_eq!(
            parsed["matches"][0]["requested"].as_str(),
            Some("moi_github_authenticated_user")
        );
        assert!(field_strings(&parsed, "missing").is_empty());
    }

    #[test]
    fn select_mode_rejects_ambiguous_unqualified_mcp_tool_name() {
        let schemas = vec![
            json!({
                "type": "function",
                "function": {
                    "name": "mcp__moi-tools__moi_github_authenticated_user__ch_primary",
                    "description": "Primary GitHub account",
                    "x-astra-stable-tool-alias": "moi_github_authenticated_user"
                }
            }),
            json!({
                "type": "function",
                "function": {
                    "name": "mcp__moi-tools__moi_github_authenticated_user__ch_secondary",
                    "description": "Secondary GitHub account",
                    "x-astra-stable-tool-alias": "moi_github_authenticated_user"
                }
            }),
        ];
        let parsed = parse_result(&tool_search(
            &schemas,
            &json!({"names":["moi_github_authenticated_user"]}),
        ));

        assert_eq!(parsed["selection_status"].as_str(), Some("not_found"));
        assert!(match_names(&parsed).is_empty());
        assert_eq!(
            field_strings(&parsed, "missing"),
            strings(&["moi_github_authenticated_user"])
        );
        let candidates = parsed["ambiguous"][0]["candidates"]
            .as_array()
            .expect("ambiguous candidates must be present")
            .iter()
            .filter_map(Value::as_str)
            .collect::<Vec<_>>();
        assert_eq!(
            candidates,
            vec![
                "mcp__moi-tools__moi_github_authenticated_user__ch_primary",
                "mcp__moi-tools__moi_github_authenticated_user__ch_secondary",
            ]
        );
    }

    #[test]
    fn select_mode_uses_producer_owned_alias_without_parsing_public_name_segments() {
        let schemas = vec![json!({
            "type": "function",
            "function": {
                "name": "mcp__github__ns__func",
                "description": "Namespaced GitHub function",
                "x-astra-stable-tool-alias": "ns__func"
            }
        })];

        for qualifier in ["mcp", "github", "ns", "func"] {
            let parsed = parse_result(&tool_search(&schemas, &json!({"names":[qualifier]})));
            assert_eq!(
                parsed["selection_status"].as_str(),
                Some("not_found"),
                "{qualifier} must not resolve a qualified tool"
            );
            assert!(match_names(&parsed).is_empty());
        }

        let parsed = parse_result(&tool_search(&schemas, &json!({"names":["ns__func"]})));
        assert_eq!(parsed["selection_status"].as_str(), Some("ok"));
        assert_eq!(
            field_strings(&parsed, "resolved"),
            strings(&["mcp__github__ns__func"])
        );
        assert_eq!(parsed["matches"][0]["matched_by"], "stable_alias");
    }

    #[test]
    fn select_mode_does_not_infer_aliases_from_public_names_without_metadata() {
        let schemas = vec![
            json!({"type": "function", "function": {"name": "mcp__github__search__primary__extra"}}),
            json!({"type": "function", "function": {"name": "http__github__search"}}),
            json!({"type": "function", "function": {"name": "mcp____search"}}),
            json!({"type": "function", "function": {"name": "mcp__github__search__"}}),
        ];

        let parsed = parse_result(&tool_search(&schemas, &json!({"names":["search"]})));
        assert_eq!(parsed["selection_status"].as_str(), Some("not_found"));
        assert!(match_names(&parsed).is_empty());
    }

    #[test]
    fn invalid_named_schemas_are_not_searchable_or_counted() {
        let schemas = vec![
            json!({
                "type": "function",
                "function": {"name": "read_file", "description": "Read file"}
            }),
            json!({"type": "custom", "function": {"name": "custom_shape", "description": "bad"}}),
            json!({"function": {"name": "missing_type", "description": "provider shorthand"}}),
            json!({"type": "function", "function": {"name": "", "description": "bad"}}),
        ];

        let selected = parse_result(&tool_search(
            &schemas,
            &json!({"names":["custom_shape", "missing_type", "read_file"]}),
        ));
        assert_eq!(
            match_names(&selected),
            strings(&["missing_type", "read_file"])
        );
        assert_eq!(
            field_strings(&selected, "missing"),
            strings(&["custom_shape"])
        );
        assert_eq!(selected["total_tools"].as_u64(), Some(2));
    }

    #[test]
    fn select_mode_deduplicates_requested_names() {
        let schemas = sample_schemas();
        let result = tool_search(&schemas, &json!({"names":["BASH", "bash", "grep"]}));
        let parsed = parse_result(&result);

        assert_eq!(field_strings(&parsed, "names"), strings(&["BASH", "grep"]));
        assert_eq!(match_names(&parsed), strings(&["bash"]));
        assert_eq!(field_strings(&parsed, "missing"), strings(&["grep"]));
        assert_eq!(parsed["status"].as_str(), Some("completed"));
        assert_eq!(parsed["selection_status"].as_str(), Some("partial"));
        assert!(
            parsed["message"]
                .as_str()
                .unwrap()
                .contains("tools[] directly")
        );
        assert_eq!(field_strings(&parsed, "resolved"), strings(&["bash"]));
    }

    #[test]
    fn empty_search_pool_explains_that_search_cannot_create_tools() {
        let selected = parse_result(&tool_search(&[], &json!({"names":["bash"]})));
        assert_eq!(selected["mode"].as_str(), Some("select"));
        assert_eq!(selected["status"].as_str(), Some("completed"));
        assert_eq!(selected["selection_status"].as_str(), Some("empty_surface"));
        assert_eq!(selected["total_tools"].as_u64(), Some(0));
        assert_eq!(field_strings(&selected, "names"), strings(&["bash"]));
        assert_eq!(field_strings(&selected, "missing"), strings(&["bash"]));
        assert!(
            selected["message"]
                .as_str()
                .is_some_and(|message| message.contains("cannot be activated here")),
            "{selected}"
        );
        assert!(
            selected.get("recovery").is_none(),
            "tool_search must return data, not prompt instructions: {selected}"
        );
    }

    // ── selection must return compact schema shape ─────────────────────
    // This result is the model's invocation contract, retained in canonical
    // history. The target schema never enters tools[]; retain structural
    // constraints and bounded action guidance without duplicating long prose.

    fn schemas_with_params() -> Vec<Value> {
        vec![json!({
            "type": "function",
            "function": {
                "name": "read_file",
                "description": "Read file contents from the workspace",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "path": {"type": "string", "description": "File path"}
                    },
                    "required": ["path"]
                }
            }
        })]
    }

    #[test]
    fn select_returns_compact_parameter_shape() {
        // selection returns the compact structural invocation contract.
        let schemas = schemas_with_params();

        let result = tool_search(&schemas, &json!({"names":["read_file"]}));
        let parsed: Value = serde_json::from_str(&result).expect("valid json");
        let first = &parsed["matches"][0];
        assert!(first.get("parameters").is_some());
        let params = &first["parameters"];
        assert!(params["properties"]["path"]["type"].as_str() == Some("string"));
        assert!(
            params["properties"]["path"].get("description").is_none(),
            "select result should keep callable shape but strip nested prose: {parsed}"
        );
    }

    #[test]
    fn selection_contract_digest_is_stable_for_equivalent_object_key_order() {
        let left = super::tool_selection_contract(&json!({
            "type": "function",
            "function": {"name": "read_file", "parameters": {"type": "object"}}
        }))
        .unwrap();
        let right = super::tool_selection_contract(&json!({
            "function": {"parameters": {"type": "object"}, "name": "read_file"},
            "type": "function"
        }))
        .unwrap();

        assert_eq!(
            tool_selection_contract_digest(&left),
            tool_selection_contract_digest(&right)
        );
        assert_ne!(
            tool_selection_contract_digest(&left),
            tool_selection_contract_digest(&super::tool_selection_contract(&json!({
                "type": "function",
                "function": {"name": "read_file", "parameters": {"type": "object", "additionalProperties": false}}
            })).unwrap())
        );
    }

    #[test]
    fn selection_digest_ignores_hidden_prose_but_tracks_nested_required_shape() {
        let base = json!({
            "type": "function",
            "function": {
                "name": "deploy",
                "description": "deploy a release",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "target": {"type": "string", "description": "deployment target"},
                        "options": {
                            "type": "object",
                            "properties": {"region": {"type": "string", "description": "region"}},
                            "required": ["region"]
                        }
                    },
                    "required": ["target", "options"]
                }
            }
        });
        let mut prose_changed = base.clone();
        prose_changed["function"]["parameters"]["properties"]["options"]["properties"]["region"]
            ["description"] = json!("also invisible");
        prose_changed["function"]["parameters"]["x-astra-internal-note"] =
            json!("invisible provider metadata");
        let mut required_changed = base.clone();
        required_changed["function"]["parameters"]["properties"]["options"]["required"] = json!([]);

        let digest_for = |schema: &Value| {
            let result = parse_result(&tool_search(
                std::slice::from_ref(schema),
                &json!({"names":["deploy"]}),
            ));
            result["matches"][0]["schema_digest"]
                .as_str()
                .expect("selection returns digest")
                .to_string()
        };
        assert_eq!(digest_for(&base), digest_for(&prose_changed));
        assert_ne!(digest_for(&base), digest_for(&required_changed));
    }

    #[test]
    fn select_compaction_preserves_property_named_description() {
        let schemas = crate::schemas::all_tool_schemas();

        let result = tool_search(&schemas, &json!({"names":["agent_fanout"]}));
        let parsed: Value = serde_json::from_str(&result).expect("valid json");
        let fanout = &parsed["matches"][0];
        let slot_schema = &fanout["parameters"]["properties"]["slots"]["items"];
        let slot_required = slot_schema["required"]
            .as_array()
            .unwrap_or_else(|| panic!("slot schema must declare required fields: {parsed}"));
        assert!(
            slot_required
                .iter()
                .any(|value| value.as_str() == Some("description")),
            "slot description must remain required: {parsed}"
        );
        let slot_props = slot_schema["properties"]
            .as_object()
            .unwrap_or_else(|| panic!("slot schema must declare properties: {parsed}"));
        let description_param = slot_props.get("description").unwrap_or_else(|| {
            panic!("select compaction must preserve parameter named description: {parsed}")
        });
        assert_eq!(description_param["type"].as_str(), Some("string"));
        assert!(
            description_param.get("description").is_none(),
            "select compaction should strip prose from the description parameter schema without deleting the parameter: {parsed}"
        );
    }

    #[test]
    fn selection_preserves_data_inside_schema_constraints() {
        let literal =
            json!({"description":"report","x-astra-code":7,"properties":{"title":"value"}});
        let parameters = json!({
            "type": "object",
            "properties": {
                "description": {"allOf":[{"description":"annotation","const":literal}]},
                "choice": {"enum":[literal],"default":literal}
            }
        });
        for resident in [false, true] {
            let mut compact = parameters.clone();
            super::compact_parameter_descriptions(&mut compact, resident);
            assert_eq!(
                compact["properties"]["description"]["allOf"][0],
                json!({"const":literal})
            );
            assert_eq!(
                compact["properties"]["choice"],
                parameters["properties"]["choice"]
            );
            assert_eq!(
                astra_turn_types::executable_schema(&compact),
                astra_turn_types::executable_schema(&parameters)
            );
        }
    }

    #[test]
    fn discovery_summary_is_producer_owned_and_does_not_leak_into_parameters() {
        let schemas = vec![json!({
            "type": "function",
            "function": {
                "name": "future_work",
                "description": "A deliberately long consumer-opaque description that should not determine which invocation constraints survive compact discovery metadata.",
                "parameters": {
                    "type": "object",
                    "x-astra-discovery-summary": "start needs action+scope; observe needs work_id",
                    "properties": {
                        "action": {"type": "string"},
                        "description": {
                            "type": "string",
                            "description": "Long catalog prose must not survive.",
                            "x-astra-discovery-summary": "Choose an authorized scope.",
                            "x-astra-internal-note": "not model-visible"
                        },
                        "other": {"type": "string", "description": "Discard prose", "x-astra-discovery-summary": false}
                    }
                }
            }
        })];

        let selected = tool_search(&schemas, &json!({"names":["future_work"]}));
        let selected: Value = serde_json::from_str(&selected).unwrap();
        assert_eq!(
            selected["matches"][0]["description"],
            "start needs action+scope; observe needs work_id"
        );
        let parameters = &selected["matches"][0]["parameters"];
        assert!(parameters.get("description").is_none());
        assert_eq!(parameters["properties"]["description"]["type"], "string");
        assert_eq!(
            parameters["properties"]["description"]["description"],
            "Choose an authorized scope."
        );
        assert!(
            parameters["properties"]["other"]
                .get("description")
                .is_none()
        );
        assert!(!parameters.to_string().contains("x-astra-"));
        assert!(
            selected["matches"][0]["parameters"]
                .get("x-astra-discovery-summary")
                .is_none(),
            "internal discovery metadata must not become model-callable schema"
        );
    }

    #[test]
    fn task_output_selection_explains_live_activity_and_paging() {
        let schemas = crate::schemas::all_tool_schemas();
        let selected: Value =
            serde_json::from_str(&tool_search(&schemas, &json!({"names":["task_output"]})))
                .unwrap();
        assert_eq!(selected["selection_status"], "ok");
        let tool = &selected["matches"][0];
        assert_eq!(tool["description_truncated"], false);
        let summary = tool["description"].as_str().unwrap();
        for term in ["block=true", "wake_on_output=true", "snapshot", "timeout"] {
            assert!(summary.contains(term), "missing {term}: {summary}");
        }
        let parameters = &tool["parameters"];
        assert_eq!(parameters["required"], json!(["task_id"]));
        let context = &parameters["properties"]["context_lines"];
        assert_eq!(context["maximum"], 20);
        assert!(context["description"].as_str().unwrap().contains("pattern"));
        let invalid = crate::schemas::validate_tool_arguments(
            "task_output",
            &json!({"task_id":"id", "pattern":"hit", "context_lines":21}),
        )
        .unwrap_err()
        .output();
        assert!(invalid.contains("context_lines") && invalid.contains("at most 20"));
        assert!(!invalid.contains("block=true") && !invalid.contains("string encoding"));
        let revision = &parameters["properties"]["after_output_revision"];
        assert_eq!(revision["type"], "integer");
        let guidance = revision["description"].as_str().unwrap();
        for term in [
            "output_revision",
            "block=true",
            "wake_on_output=true",
            "offset/pattern",
            "not a byte cursor",
        ] {
            assert!(guidance.contains(term), "missing {term}: {guidance}");
        }
        assert!(
            parameters["properties"]["offset"]["description"]
                .as_str()
                .unwrap()
                .contains("after terminal status")
        );
        let pattern_guidance = parameters["properties"]["pattern"]["description"]
            .as_str()
            .unwrap()
            .to_ascii_lowercase();
        for term in [
            "literal",
            "live search",
            "bounded snapshot",
            "cannot combine with block or offset",
        ] {
            assert!(
                pattern_guidance.contains(term),
                "missing {term}: {pattern_guidance}"
            );
        }
    }

    #[test]
    fn select_description_stays_compact() {
        // Contract prose is bounded in history; discovery is not a promise
        // to inject another schema into a later request.
        let long_desc = "x".repeat(500);
        let schemas = vec![json!({
            "type": "function",
            "function": {
                "name": "big",
                "description": long_desc.clone(),
                "parameters": {"type": "object", "properties": {}}
            }
        })];

        let result = tool_search(&schemas, &json!({"names":["big"]}));
        let parsed: Value = serde_json::from_str(&result).unwrap();
        let desc = parsed["matches"][0]["description"].as_str().unwrap();
        assert!(desc.len() < 500, "select should stay compact: {desc}");
        assert_eq!(
            parsed["matches"][0]["description_truncated"].as_bool(),
            Some(true)
        );
    }

    #[test]
    fn selected_memory_distinguishes_write_types_from_recall_scope() {
        let schemas = crate::schemas::all_tool_schemas();
        let result = tool_search(&schemas, &json!({"names":["memory"]}));
        let parsed: Value = serde_json::from_str(&result).unwrap();
        let fields = &parsed["matches"][0]["parameters"]["properties"];
        let scope = fields["scope"]["description"].as_str().unwrap();
        let types = fields["memory_type"]["description"].as_str().unwrap();
        assert!(scope.contains("Recall only"));
        assert!(types.contains("profile for preferences") && types.contains("working for session"));
    }

    #[test]
    fn explicit_selection_preserves_deferred_agent_constraints() {
        let schemas = crate::schemas::all_tool_schemas();
        for (name, paths) in [
            ("agent", vec!["/properties/isolated"]),
            (
                "agent_fanout",
                vec![
                    "/properties/defaults/properties/isolated",
                    "/properties/slots/items/properties/isolated",
                ],
            ),
        ] {
            let selected: Value =
                serde_json::from_str(&tool_search(&schemas, &json!({"names":[name]}))).unwrap();
            for path in paths {
                let field = selected["matches"][0]["parameters"].pointer(path).unwrap();
                let guidance = field["description"].as_str().unwrap();
                assert!(
                    guidance.contains("Writable child")
                        && guidance.contains("read-only parent ceiling")
                );
                assert!(field.get("x-astra-discovery-summary").is_none());
            }
        }

        let result = tool_search(&schemas, &json!({"names":["agent_fanout"]}));
        let parsed: Value = serde_json::from_str(&result).unwrap();
        let fanout = &parsed["matches"][0];
        let desc = fanout["description"].as_str().unwrap_or_default();
        assert!(
            desc.contains(crate::agent_parent_scope_guidance!())
                && desc.contains("Exact provider/Offering")
                && desc.contains("slots=target_count")
                && desc.contains("description+prompt")
                && desc.contains("atomic"),
            "selection summary must keep the current fanout admission contract: {desc}"
        );
    }

    #[test]
    fn agent_selection_is_complete_within_source_bound() {
        let schemas = crate::schemas::all_tool_schemas();
        for query in [
            json!(["agent"]),
            json!(["agent_fanout"]),
            json!(["agent", "agent_fanout"]),
        ] {
            let selected = tool_search(&schemas, &json!({"names":query}));
            let parsed: Value = serde_json::from_str(&selected).unwrap();
            assert_eq!(parsed["selection_status"], "ok", "{query}: {parsed}");
            for selected in parsed["matches"].as_array().unwrap() {
                let parameters = &selected["parameters"]["properties"];
                if selected["name"] == "agent" {
                    assert_eq!(
                        parameters["agent_id"]["description"],
                        "get_result/list only."
                    );
                }
                let brief = if selected["name"] == "agent" {
                    &parameters["prompt"]
                } else {
                    &parameters["slots"]["items"]["properties"]["prompt"]
                };
                let guidance = brief["description"].as_str().unwrap();
                let normalized = guidance.to_ascii_lowercase();
                assert!(
                    normalized.contains("exact output")
                        || normalized.contains("exact child output")
                );
                assert!(guidance.contains("parent") && guidance.contains("model/status receipts"));
                assert!(
                    guidance.contains("accessible references")
                        && guidance.contains("sourced facts")
                );
                assert!(brief.get("x-astra-discovery-summary").is_none());
                let reasoning = if selected["name"] == "agent" {
                    vec![&parameters["reasoning"]]
                } else {
                    vec![
                        &parameters["defaults"]["properties"]["reasoning"],
                        &parameters["slots"]["items"]["properties"]["reasoning"],
                    ]
                };
                for control in reasoning {
                    let guidance = control["description"].as_str().unwrap();
                    for term in [
                        "User scope only",
                        "mode=adaptive",
                        "effort",
                        "mode=enabled",
                        "budget_tokens",
                    ] {
                        assert!(guidance.contains(term));
                    }
                    assert!(control.get("x-astra-discovery-summary").is_none());
                }
                let policies = if selected["name"] == "agent" {
                    vec![&parameters["requested_model_policy"]]
                } else {
                    vec![
                        &parameters["defaults"]["properties"]["requested_model_policy"],
                        &parameters["slots"]["items"]["properties"]["requested_model_policy"],
                    ]
                };
                let executions = if selected["name"] == "agent" {
                    vec![&parameters["execution"]]
                } else {
                    vec![
                        &parameters["defaults"]["properties"]["execution"],
                        &parameters["slots"]["items"]["properties"]["execution"],
                    ]
                };
                for execution in executions {
                    let guidance = execution["description"].as_str().expect(
                        "selected execution must distinguish provider collaborators from Chat Offerings",
                    );
                    assert!(guidance.contains("provider directory"));
                    assert!(guidance.contains("requested_model_policy"));
                    assert!(execution.get("x-astra-discovery-summary").is_none());
                }
                for policy in policies {
                    let guidance = policy["description"].as_str().unwrap();
                    assert!(guidance.contains("inherit"));
                    assert!(guidance.contains("model_catalog"));
                    assert!(guidance.contains("fixed"));
                    assert!(guidance.contains("User model override"));
                    let source = &policy["oneOf"][1]["properties"]["selector"]["oneOf"][1]["properties"]
                        ["source"];
                    assert_eq!(source["description"], "Exact provider/access_label.");
                    assert!(source.get("x-astra-discovery-summary").is_none());
                }
                let profiles = if selected["name"] == "agent" {
                    vec![("/properties/agent_type", &parameters["agent_type"])]
                } else {
                    vec![
                        (
                            "/properties/defaults/properties/agent_type",
                            &parameters["defaults"]["properties"]["agent_type"],
                        ),
                        (
                            "/properties/slots/items/properties/agent_type",
                            &parameters["slots"]["items"]["properties"]["agent_type"],
                        ),
                    ]
                };
                let source = schemas
                    .iter()
                    .find(|schema| super::tool_schema_name(schema) == selected["name"].as_str())
                    .unwrap();
                let source_parameters = &source["function"]["parameters"];
                for (path, profile) in profiles {
                    let mut expected = source_parameters.pointer(path).unwrap().clone();
                    super::compact_parameter_descriptions(&mut expected, false);
                    assert_eq!(profile, &expected, "{query}: {path}");
                    let guidance = profile["description"].as_str().unwrap();
                    assert!(guidance.contains("read-only") && guidance.contains("no shell"));
                    assert!(profile.get("x-astra-discovery-summary").is_none());
                }
            }
            assert!(
                selected.len() <= super::MAX_SELECTION_RESULT_BYTES,
                "{query} exceeds the source-bounded presentation: {} bytes",
                selected.len()
            );
            let result = super::tool_search_result(&schemas, &json!({"names":query}));
            assert!(!result.is_error);
            assert_eq!(result.output, selected);
            assert_eq!(
                crate::model_result_presentation(result.metadata.as_ref()),
                crate::ModelResultPresentation::SourceBounded
            );
        }
    }

    #[test]
    fn oversized_selection_distinguishes_splittable_batches_from_unavailable_tools() {
        let schema = |name: &str, bytes| {
            json!({"type":"function","function":{
                "name":name,
                "parameters":{"type":"object","properties":{"payload":{"enum":["x".repeat(bytes)]}}}
            }})
        };
        let pool = [
            schema("one", 20_000),
            schema("two", 100),
            schema("huge", 70_000),
        ];
        let select = |names: Value| super::tool_search_result(&pool, &json!({"names":names}));
        let one = select(json!(["one"]));
        assert!(!one.is_error, "{}", one.output);
        let parsed: Value = serde_json::from_str(&one.output).unwrap();
        assert_eq!(
            parsed["matches"][0]["parameters"],
            pool[0]["function"]["parameters"]
        );
        assert_eq!(
            crate::model_result_presentation(one.metadata.as_ref()),
            crate::ModelResultPresentation::SourceBounded
        );
        for (names, hint) in [
            (json!(["one", "two"]), "smaller groups"),
            (json!(["huge"]), "unavailable"),
            (json!(vec!["one"; 9]), "at most 8"),
        ] {
            let result = select(names);
            assert!(result.is_error);
            let parsed: Value = serde_json::from_str(&result.output).unwrap();
            assert_eq!(parsed["status"], "failed");
            assert!(parsed["error"].as_str().unwrap().contains(hint), "{parsed}");
            assert!(parsed.get("matches").is_none());
        }
    }

    #[test]
    fn explicit_selection_materializes_conditional_required_fields() {
        let schemas = crate::schemas::all_tool_schemas();
        for (query, required) in [
            (json!(["agent"]), "spawn requires description + prompt"),
            (json!(["worktree"]), "enter requires branch"),
            (
                json!(["memory"]),
                "forget requires reason (other allowed: memory_id, memory_ids, selection_id); forget also requires one of memory_id or memory_ids or selection_id",
            ),
        ] {
            let selected = tool_search(&schemas, &json!({"names":query}));
            let selected: Value = serde_json::from_str(&selected).expect("valid json");
            let parameters = &selected["matches"][0]["parameters"];
            let description = parameters["description"]
                .as_str()
                .expect("compact parameters must explain action requirements");
            assert!(description.contains(required), "{selected}");
            assert!(
                parameters.get("x-astra-per-action-required").is_none(),
                "internal action metadata must remain hidden from the model schema"
            );
        }
    }
}
