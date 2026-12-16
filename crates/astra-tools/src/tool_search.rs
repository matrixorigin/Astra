//! Tool search over available tool schemas.
//!
//! Takes a set of tool schemas and an explicit selection, returning compact
//! activation metadata. Natural-language intent resolution belongs to the
//! model that sees the deferred catalog; this module never guesses intent
//! from overlapping description text.
//! Extracted from edge_tools as a standalone function.

use astra_core::tool_offer::is_mcp_namespaced_tool_name;
use astra_turn_types::STABLE_TOOL_ALIAS_SCHEMA_KEY;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const SELECT_DESCRIPTION_MAX_CHARS: usize = 220;
/// Selection evidence must reach the model whole. The server and CLI mark a
/// successful selection as source-bounded instead of applying generic 8K
/// truncation; oversized batches fail atomically and can be selected in
/// smaller groups.
pub const MAX_SELECTION_RESULT_BYTES: usize = 16_000;
const TOOL_RESULT_STATUS_COMPLETED: &str = "completed";
const TOOL_RESULT_STATUS_FAILED: &str = "failed";

/// Activate available tool schemas by explicit name.
///
/// The `schemas` parameter should be a slice of tool schema JSON values,
/// each with a `function.name` and `function.description` field.
///
/// Query mode: `select:tool_name` or `select:a,b,c`.
pub fn tool_search(schemas: &[Value], args: &Value) -> String {
    let query = match args.get("query").and_then(Value::as_str) {
        Some(q) => {
            let trimmed = q.trim();
            if trimmed.is_empty() {
                return tool_search_error("'query' is required").to_string();
            }
            trimmed
        }
        None => return tool_search_error("'query' is required").to_string(),
    };

    let valid_schemas: Vec<&Value> = schemas
        .iter()
        .filter(|schema| tool_schema_name(schema).is_some())
        .collect();

    // Direct selection mode: select:tool_name or select:a,b,c.
    // Returns the compact schema-addressed contract. The host records the
    // selection for typed admission; it must not reinsert the full target
    // schema into the repeated provider `tools[]` prefix.
    if let Some(requested) = selected_tool_names(query) {
        if requested.is_empty() {
            return tool_search_error("'select:' requires at least one tool name").to_string();
        }
        let mut found = Vec::new();
        let mut resolved = Vec::new();
        let mut missing = Vec::new();
        let mut ambiguous = Vec::new();

        for name in &requested {
            match resolve_select_tool(&valid_schemas, name) {
                SelectResolution::Found {
                    schema: tool,
                    canonical_name,
                    matched_by,
                } => {
                    let Some(mut entry) = tool_selection_contract(tool) else {
                        missing.push(name.clone());
                        continue;
                    };
                    // This addresses the exact compact contract the model saw,
                    // not hidden provider metadata. Runtime admission still
                    // independently re-resolves the current provider binding.
                    let selection_digest = tool_selection_contract_digest(&entry);
                    if let Some(obj) = entry.as_object_mut() {
                        obj.insert("schema_digest".to_string(), Value::String(selection_digest));
                    }
                    if let Some(matched_by) = matched_by
                        && let Some(obj) = entry.as_object_mut()
                    {
                        obj.insert("requested".to_string(), json!(name));
                        obj.insert("matched_by".to_string(), json!(matched_by));
                    }
                    resolved.push(canonical_name.to_string());
                    found.push(entry);
                }
                SelectResolution::Ambiguous { candidates } => {
                    ambiguous.push(json!({
                        "requested": name,
                        "candidates": candidates,
                    }));
                    missing.push(name.clone());
                }
                SelectResolution::Missing => {
                    missing.push(name.clone());
                }
            }
        }

        let outcome = select_outcome(valid_schemas.len(), found.len(), missing.len());
        let mut result = json!({
            "mode": "select",
            "status": TOOL_RESULT_STATUS_COMPLETED,
            "selection_status": outcome,
            "query": query,
            "invocation": "Selection never changes tools[], even when the tool name is already resident. Native calls must match their current tools[] schema. If the tool is absent from tools[] or needs selected-only arguments, call invoke_tool with name=matches[].name and arguments=the selected tool's arguments.",
            "requested": requested,
            "resolved": resolved,
            "matches": found,
            "missing": missing,
            "ambiguous": ambiguous,
            "total_tools": valid_schemas.len()
        });
        let message = select_message(outcome, &result);
        add_tool_search_guidance(&mut result, outcome, message);
        let output = result.to_string();
        return if output.len() <= MAX_SELECTION_RESULT_BYTES {
            output
        } else {
            tool_search_error("Selection contract is too large to present completely; select fewer tools at once.").to_string()
        };
    }

    tool_search_error(
        "'query' must use select:NAME or select:NAME1,NAME2; intent matching is not performed",
    )
    .to_string()
}

/// Shared server/CLI/default-executor result contract. Only a complete,
/// producer-bounded selection is presented inline and can become activation
/// evidence; an oversized or malformed request is an ordinary tool failure.
pub fn tool_search_result(schemas: &[Value], args: &Value) -> crate::ToolResult {
    let output = tool_search(schemas, args);
    let completed = serde_json::from_str::<Value>(&output)
        .ok()
        .is_some_and(|value| value["status"] == TOOL_RESULT_STATUS_COMPLETED);
    if !completed {
        crate::ToolResult::error(output)
    } else {
        crate::ToolResult::text(output).with_source_bounded_model_projection()
    }
}

pub fn selection_presentation_failure() -> crate::ToolResult {
    crate::ToolResult::error(
        tool_search_error(
            "Selection result could not be delivered intact; select fewer tools or retry.",
        )
        .to_string(),
    )
}

pub use astra_core::tool_schema::tool_schema_name;

/// Compact structural contract returned to a model after `select:NAME`.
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

/// Parse the same explicit-selection contract used by tool_search. Consumers
/// resolving lazy sources must not introduce different whitespace or case rules.
pub fn selected_tool_names(query: &str) -> Option<Vec<String>> {
    let names = select_payload(query.trim())?;
    let mut requested = Vec::new();
    for name in names
        .split(',')
        .map(str::trim)
        .filter(|name| !name.is_empty())
    {
        if !requested
            .iter()
            .any(|existing: &String| selection_names_equal(existing, name))
        {
            requested.push(name.to_string());
        }
    }
    Some(requested)
}

fn select_payload(query: &str) -> Option<&str> {
    const SELECT_PREFIX: &str = "select:";
    has_query_prefix(query, SELECT_PREFIX).then(|| &query[SELECT_PREFIX.len()..])
}

fn has_query_prefix(query: &str, prefix: &str) -> bool {
    query
        .get(..prefix.len())
        .is_some_and(|actual| actual.eq_ignore_ascii_case(prefix))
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

fn selection_names_equal(first: &str, second: &str) -> bool {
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

    let stable_alias_resolution = resolve_stable_alias_tool(schemas, requested);
    if !matches!(stable_alias_resolution, SelectResolution::Missing) {
        return stable_alias_resolution;
    }

    let requested_lower = requested.to_ascii_lowercase();
    let mut prefix_matches: Vec<(&'a Value, &'a str)> = schemas
        .iter()
        .copied()
        .filter_map(|schema| tool_schema_name(schema).map(|name| (schema, name)))
        .filter(|(_, name)| {
            (!name.contains("__") || requested.contains("__"))
                && if is_mcp_namespaced_tool_name(name) {
                    name.starts_with(requested)
                } else {
                    name.to_ascii_lowercase().starts_with(&requested_lower)
                }
        })
        .collect();
    prefix_matches.sort_by_key(|(_, name)| *name);
    match prefix_matches.as_slice() {
        [(schema, name)] => SelectResolution::Found {
            schema,
            canonical_name: name,
            matched_by: Some("unique_prefix"),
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

// Runtime public names may contain provider namespaces, sanitized native
// separators, or instance qualifiers. Only producer-owned schema metadata can
// identify the stable alias used by capability contracts; consumers never
// infer that boundary from public-name text.
fn resolve_stable_alias_tool<'a>(
    schemas: &'a [&'a Value],
    requested: &str,
) -> SelectResolution<'a> {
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

fn select_outcome(total_tools: usize, found: usize, missing: usize) -> &'static str {
    if total_tools == 0 {
        "empty_surface"
    } else if missing == 0 {
        "ok"
    } else if found == 0 {
        "not_found"
    } else {
        "partial"
    }
}

fn add_tool_search_guidance(result: &mut Value, outcome: &str, message: Option<String>) {
    if outcome == "ok" {
        return;
    }
    let Some(object) = result.as_object_mut() else {
        return;
    };
    if let Some(message) = message {
        object.insert("message".to_string(), Value::String(message));
    }
}

fn select_message(status: &str, result: &Value) -> Option<String> {
    let missing = string_array_field(result, "missing");
    let ambiguous = result
        .get("ambiguous")
        .and_then(Value::as_array)
        .map(|entries| {
            entries
                .iter()
                .filter_map(|entry| {
                    let requested = entry.get("requested")?.as_str()?;
                    let candidates = entry
                        .get("candidates")?
                        .as_array()?
                        .iter()
                        .filter_map(Value::as_str)
                        .collect::<Vec<_>>();
                    (!candidates.is_empty())
                        .then(|| format!("{requested} could mean {}", candidates.join(", ")))
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    match status {
        "empty_surface" => Some(format!(
            "No tools are searchable in this turn. Requested tools are not available: {}.",
            missing.join(", ")
        )),
        "not_found" if !ambiguous.is_empty() => Some(format!(
            "Requested tool name is ambiguous: {}. Retry select: with an exact tool name.",
            ambiguous.join("; ")
        )),
        "not_found" => Some(format!(
            "Requested tools are not available in this turn: {}.",
            missing.join(", ")
        )),
        "partial" => Some(format!(
            "Some requested tools are not available in this turn: {}.",
            missing.join(", ")
        )),
        _ => None,
    }
}

fn string_array_field(value: &Value, field: &str) -> Vec<String> {
    value
        .get(field)
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(ToString::to_string)
        .collect()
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
    match value {
        Value::Object(map) => {
            map.remove("description");
            if let Some(Value::String(summary)) = map.remove("x-astra-discovery-summary") {
                map.insert("description".to_string(), Value::String(summary));
            }
            if !retain_internal_metadata {
                map.retain(|key, _| !key.starts_with("x-astra-"));
            }
            for (key, child) in map {
                if is_schema_map_key(key) {
                    compact_schema_map_descriptions(child, retain_internal_metadata);
                } else {
                    compact_parameter_descriptions(child, retain_internal_metadata);
                }
            }
        }
        Value::Array(values) => {
            for child in values {
                compact_parameter_descriptions(child, retain_internal_metadata);
            }
        }
        _ => {}
    }
}

fn compact_schema_map_descriptions(value: &mut Value, retain_internal_metadata: bool) {
    match value {
        Value::Object(map) => {
            for child in map.values_mut() {
                compact_parameter_descriptions(child, retain_internal_metadata);
            }
        }
        Value::Array(values) => {
            for child in values {
                compact_parameter_descriptions(child, retain_internal_metadata);
            }
        }
        _ => {}
    }
}

fn is_schema_map_key(key: &str) -> bool {
    matches!(
        key,
        "properties" | "patternProperties" | "$defs" | "definitions" | "dependentSchemas"
    )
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
    fn natural_language_query_never_guesses_tool_intent() {
        let schemas = sample_schemas();
        let result = tool_search(
            &schemas,
            &json!({"query": "read a file and inspect its contents"}),
        );
        let parsed = parse_result(&result);

        assert_eq!(parsed["mode"].as_str(), Some("error"));
        assert_eq!(parsed["status"].as_str(), Some("failed"));
        assert!(
            parsed["error"]
                .as_str()
                .is_some_and(|error| error.contains("intent matching is not performed")),
            "description overlap must never select a tool: {parsed}"
        );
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

        let result = tool_search(&schemas, &json!({"query": "select:bash"}));
        let parsed = parse_result(&result);

        assert_eq!(parsed["mode"].as_str(), Some("select"));
        assert_eq!(parsed["query"].as_str(), Some("select:bash"));
        assert_eq!(field_strings(&parsed, "requested"), strings(&["bash"]));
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
                    && guidance.contains("even when the tool name is already resident")),
            "selection must explain the carrier path without changing native tools: {parsed}"
        );
    }

    #[test]
    fn select_mode_reports_missing_names_verbatim() {
        let schemas: Vec<Value> = vec![json!({
            "type": "function",
            "function": {"name": "read_file", "description": "rf"}
        })];

        let result = tool_search(&schemas, &json!({"query": "select:nonexistent"}));
        let parsed = parse_result(&result);
        assert_eq!(match_names(&parsed), Vec::<String>::new());
        assert_eq!(
            field_strings(&parsed, "requested"),
            strings(&["nonexistent"])
        );
        assert_eq!(field_strings(&parsed, "missing"), strings(&["nonexistent"]));
        assert_eq!(parsed["status"].as_str(), Some("completed"));
        assert_eq!(parsed["selection_status"].as_str(), Some("not_found"));
        assert!(
            parsed["message"]
                .as_str()
                .is_some_and(|message| message.contains("not available in this turn")),
            "{parsed}"
        );
        assert!(
            parsed.get("recovery").is_none(),
            "tool_search must return data, not prompt instructions: {parsed}"
        );

        let result = tool_search(&schemas, &json!({"query": "select:missing_tool"}));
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
        let result = tool_search(&schemas, &json!({"query": "select:agent_spawn"}));
        let parsed = parse_result(&result);

        assert_eq!(match_names(&parsed), Vec::<String>::new());
        assert_eq!(
            field_strings(&parsed, "requested"),
            strings(&["agent_spawn"])
        );
        assert_eq!(field_strings(&parsed, "missing"), strings(&["agent_spawn"]));
    }

    #[test]
    fn select_mode_prefix_is_case_insensitive() {
        let schemas = sample_schemas();
        let result = tool_search(&schemas, &json!({"query": "Select:BASH"}));
        let parsed = parse_result(&result);
        assert_eq!(parsed["query"].as_str(), Some("Select:BASH"));
        assert_eq!(parsed["mode"].as_str(), Some("select"));
        assert_eq!(field_strings(&parsed, "requested"), strings(&["BASH"]));
        assert_eq!(match_names(&parsed), strings(&["bash"]));
        assert!(parsed["matches"][0].get("score").is_none());
        assert!(field_strings(&parsed, "missing").is_empty());
    }

    #[test]
    fn select_mode_unique_prefix_resolves_canonical_tool_name() {
        let schemas = sample_schemas();
        let result = tool_search(&schemas, &json!({"query": "select:gitH"}));
        let parsed = parse_result(&result);

        assert_eq!(parsed["status"].as_str(), Some("completed"));
        assert_eq!(parsed["selection_status"].as_str(), Some("ok"));
        assert_eq!(field_strings(&parsed, "requested"), strings(&["gitH"]));
        assert_eq!(field_strings(&parsed, "resolved"), strings(&["github"]));
        assert_eq!(match_names(&parsed), strings(&["github"]));
        assert_eq!(
            parsed["matches"][0]["matched_by"].as_str(),
            Some("unique_prefix")
        );
        assert_eq!(parsed["matches"][0]["requested"].as_str(), Some("gitH"));
        assert!(field_strings(&parsed, "missing").is_empty());
    }

    #[test]
    fn select_mode_preserves_case_distinct_mcp_aliases() {
        let schemas = [
            json!({"type": "function", "function": {"name": "mcp__catalog__getOrder"}}),
            json!({"type": "function", "function": {"name": "mcp__catalog__getorder"}}),
        ];
        let query = json!({"query": "select:mcp__catalog__getorder"});
        assert_eq!(
            match_names(&parse_result(&tool_search(&schemas, &query))),
            strings(&["mcp__catalog__getorder"])
        );
        let both = json!({"query": "select:mcp__catalog__getOrder,mcp__catalog__getorder"});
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
            &json!({"query": "select:moi_github_authenticated_user"}),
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
            &json!({"query": "select:moi_github_authenticated_user"}),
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
            let parsed = parse_result(&tool_search(
                &schemas,
                &json!({"query": format!("select:{qualifier}")}),
            ));
            assert_eq!(
                parsed["selection_status"].as_str(),
                Some("not_found"),
                "{qualifier} must not resolve a qualified tool"
            );
            assert!(match_names(&parsed).is_empty());
        }

        let parsed = parse_result(&tool_search(&schemas, &json!({"query": "select:ns__func"})));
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

        let parsed = parse_result(&tool_search(&schemas, &json!({"query": "select:search"})));
        assert_eq!(parsed["selection_status"].as_str(), Some("not_found"));
        assert!(match_names(&parsed).is_empty());
    }

    #[test]
    fn select_mode_ambiguous_prefix_does_not_guess() {
        let schemas = vec![
            json!({
                "type": "function",
                "function": {"name": "read_file", "description": "Read file"}
            }),
            json!({
                "type": "function",
                "function": {"name": "read_metadata", "description": "Read metadata"}
            }),
        ];
        let result = tool_search(&schemas, &json!({"query": "select:"}));
        let parsed = parse_result(&result);
        assert_eq!(parsed["status"].as_str(), Some("failed"));
        assert_eq!(
            parsed["error"].as_str(),
            Some("'select:' requires at least one tool name")
        );

        let result = tool_search(&schemas, &json!({"query": "select:read"}));
        let parsed = parse_result(&result);

        assert_eq!(parsed["status"].as_str(), Some("completed"));
        assert_eq!(parsed["selection_status"].as_str(), Some("not_found"));
        assert_eq!(match_names(&parsed), Vec::<String>::new());
        assert_eq!(field_strings(&parsed, "missing"), strings(&["read"]));
        let candidates = parsed["ambiguous"][0]["candidates"]
            .as_array()
            .expect("ambiguous candidates must be present")
            .iter()
            .filter_map(Value::as_str)
            .collect::<Vec<_>>();
        assert_eq!(candidates, vec!["read_file", "read_metadata"]);
        assert!(
            parsed["message"]
                .as_str()
                .is_some_and(|message| message.contains("Retry select: with an exact tool name")),
            "{parsed}"
        );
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
            &json!({"query": "select:custom_shape,missing_type,read_file"}),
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
        let result = tool_search(&schemas, &json!({"query": "select:BASH,bash,grep"}));
        let parsed = parse_result(&result);

        assert_eq!(
            field_strings(&parsed, "requested"),
            strings(&["BASH", "grep"])
        );
        assert_eq!(match_names(&parsed), strings(&["bash"]));
        assert_eq!(field_strings(&parsed, "missing"), strings(&["grep"]));
        assert_eq!(parsed["status"].as_str(), Some("completed"));
        assert_eq!(parsed["selection_status"].as_str(), Some("partial"));
    }

    #[test]
    fn error_queries_return_error() {
        // Empty or whitespace-only queries must error — the contract is
        // "missing query = error".
        let schemas = sample_schemas();
        for q in &["", "   ", "\t", "\n\n", " \t \n "] {
            let result = tool_search(&schemas, &json!({"query": q}));
            let parsed = parse_result(&result);
            assert_eq!(parsed["status"].as_str(), Some("failed"), "query {q:?}");
            assert_eq!(parsed["error"].as_str(), Some("'query' is required"));
        }
        let result = tool_search(&schemas, &json!({}));
        let parsed = parse_result(&result);
        assert_eq!(parsed["status"].as_str(), Some("failed"));
        assert_eq!(parsed["error"].as_str(), Some("'query' is required"));
    }

    #[test]
    fn select_mode_requires_at_least_one_name() {
        let schemas = sample_schemas();
        for query in &["select:", "select:   ", "SELECT: , , "] {
            let result = tool_search(&schemas, &json!({"query": query}));
            let parsed = parse_result(&result);
            assert_eq!(parsed["status"].as_str(), Some("failed"), "query {query:?}");
            assert_eq!(
                parsed["error"].as_str(),
                Some("'select:' requires at least one tool name"),
                "query {query:?}"
            );
        }
    }

    #[test]
    fn empty_search_pool_explains_that_search_cannot_create_tools() {
        let selected = parse_result(&tool_search(&[], &json!({"query": "select:bash"})));
        assert_eq!(selected["mode"].as_str(), Some("select"));
        assert_eq!(selected["status"].as_str(), Some("completed"));
        assert_eq!(selected["selection_status"].as_str(), Some("empty_surface"));
        assert_eq!(selected["total_tools"].as_u64(), Some(0));
        assert_eq!(field_strings(&selected, "requested"), strings(&["bash"]));
        assert_eq!(field_strings(&selected, "missing"), strings(&["bash"]));
        assert!(
            selected["message"]
                .as_str()
                .is_some_and(|message| message.contains("No tools are searchable")),
            "{selected}"
        );
        assert!(
            selected.get("recovery").is_none(),
            "tool_search must return data, not prompt instructions: {selected}"
        );
    }

    // ── select: mode must return compact schema shape ─────────────────────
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
        // select: mode returns the compact structural invocation contract.
        let schemas = schemas_with_params();

        let result = tool_search(&schemas, &json!({"query": "select:read_file"}));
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
                &json!({"query": "select:deploy"}),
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

        let result = tool_search(&schemas, &json!({"query": "select:agent_fanout"}));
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

        let selected = tool_search(&schemas, &json!({"query": "select:future_work"}));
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
        let selected: Value = serde_json::from_str(&tool_search(
            &schemas,
            &json!({"query": "select:task_output"}),
        ))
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
        assert!(
            pattern_guidance.contains("live search"),
            "{pattern_guidance}"
        );
        assert!(
            pattern_guidance.contains("bounded snapshot"),
            "{pattern_guidance}"
        );
        assert!(
            pattern_guidance.contains("cannot combine with block or offset"),
            "{pattern_guidance}"
        );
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

        let result = tool_search(&schemas, &json!({"query": "select:big"}));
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
        let result = tool_search(&schemas, &json!({"query": "select:memory"}));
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
            let selected: Value = serde_json::from_str(&tool_search(
                &schemas,
                &json!({"query": format!("select:{name}")}),
            ))
            .unwrap();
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

        let result = tool_search(&schemas, &json!({"query": "select:agent_fanout"}));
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
            "select:agent",
            "select:agent_fanout",
            "select:agent,agent_fanout",
        ] {
            let selected = tool_search(&schemas, &json!({"query": query}));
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
            let result = super::tool_search_result(&schemas, &json!({"query":query}));
            assert!(!result.is_error);
            assert_eq!(result.output, selected);
            assert_eq!(
                crate::model_result_presentation(result.metadata.as_ref()),
                crate::ModelResultPresentation::SourceBounded
            );
        }
    }

    #[test]
    fn oversized_selection_fails_atomically_without_activation_evidence() {
        let schemas = (0..100)
            .map(|index| {
                json!({"type":"function","function":{
                    "name":format!("tool_{index}"),
                    "description":"bounded selection test",
                    "parameters":{"type":"object","properties":{
                        "value":{"type":"string","enum":["x".repeat(200)]}
                    }}
                }})
            })
            .collect::<Vec<_>>();
        let query = format!(
            "select:{}",
            (0..100)
                .map(|index| format!("tool_{index}"))
                .collect::<Vec<_>>()
                .join(",")
        );
        let result = super::tool_search_result(&schemas, &json!({"query":query}));
        assert!(result.is_error);
        let parsed: Value = serde_json::from_str(&result.output).unwrap();
        assert_eq!(parsed["status"], "failed");
        assert!(parsed.get("matches").is_none());
        assert!(result.output.len() <= super::MAX_SELECTION_RESULT_BYTES);
        assert_eq!(
            crate::model_result_presentation(result.metadata.as_ref()),
            crate::ModelResultPresentation::Generic
        );
    }

    #[test]
    fn explicit_selection_materializes_conditional_required_fields() {
        let schemas = crate::schemas::all_tool_schemas();
        for (query, required) in [
            ("select:agent", "spawn requires description + prompt"),
            ("select:worktree", "enter requires branch"),
        ] {
            let selected = tool_search(&schemas, &json!({"query": query}));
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
