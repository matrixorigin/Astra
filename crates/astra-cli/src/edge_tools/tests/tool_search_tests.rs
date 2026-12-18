use std::collections::HashSet;

use super::{ToolExecutor, assert_tool_invalid_args};
use serde_json::{Value, json};

fn executor() -> ToolExecutor {
    let dir = tempfile::tempdir().unwrap();
    ToolExecutor::new(dir.path())
}

fn schema(name: &str) -> Value {
    json!({"type": "function", "function": {"name": name}})
}

fn set_visible(executor: &ToolExecutor, names: &[&str]) {
    let schemas: Vec<Value> = names.iter().map(|name| schema(name)).collect();
    executor.set_current_visible_tool_schemas(&schemas);
}

async fn run_search(executor: &ToolExecutor, args: Value) -> Value {
    let output = executor.execute("tool_search", &args).await;
    serde_json::from_str(&output)
        .unwrap_or_else(|error| panic!("tool_search must return JSON, got {error}: {output}"))
}

fn field_strings(value: &Value, field: &str) -> Vec<String> {
    value[field]
        .as_array()
        .unwrap_or_else(|| panic!("{field} must be an array in {value}"))
        .iter()
        .map(|value| {
            value
                .as_str()
                .unwrap_or_else(|| panic!("{field} entries must be strings in {value}"))
                .to_string()
        })
        .collect()
}

fn match_names(value: &Value) -> Vec<String> {
    value["matches"]
        .as_array()
        .unwrap_or_else(|| panic!("matches must be an array in {value}"))
        .iter()
        .map(|entry| {
            entry["name"]
                .as_str()
                .unwrap_or_else(|| panic!("match entry must have string name in {entry}"))
                .to_string()
        })
        .collect()
}

fn strings(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| (*name).to_string()).collect()
}

#[tokio::test]
async fn tool_search_missing_or_blank_names_returns_typed_contract_error() {
    let executor = executor();
    set_visible(&executor, &["tool_search"]);

    let missing =
        astra_tools::ToolExecutor::execute_with_metadata(&executor, "tool_search", &json!({}))
            .await;
    assert_tool_invalid_args(&missing);

    let blank = astra_tools::ToolExecutor::execute_with_metadata(
        &executor,
        "tool_search",
        &json!({"names": ["   "]}),
    )
    .await;
    assert_tool_invalid_args(&blank);
}

#[tokio::test]
async fn direct_tool_search_fails_closed_without_installed_surface() {
    let executor = executor();
    executor.clear_current_tool_surface_for_tests();

    let parsed: Value =
        serde_json::from_str(&executor.tool_search(&json!({"names":["bash"]})).output).unwrap();

    assert_eq!(parsed["mode"].as_str(), Some("select"));
    assert_eq!(parsed["status"].as_str(), Some("completed"));
    assert_eq!(parsed["selection_status"].as_str(), Some("empty_surface"));
    assert_eq!(parsed["total_tools"].as_u64(), Some(0));
    assert!(match_names(&parsed).is_empty());
    assert_eq!(field_strings(&parsed, "missing"), strings(&["bash"]));
    assert!(
        parsed.get("recovery").is_none(),
        "tool_search must return data, not prompt instructions: {parsed}"
    );
}

#[tokio::test]
async fn select_resolves_only_current_visible_tools_with_full_schema() {
    let executor = executor();
    set_visible(&executor, &["bash", "rollback_file_edits", "tool_search"]);

    let parsed = run_search(&executor, json!({"names":["bash"]})).await;

    assert_eq!(parsed["mode"].as_str(), Some("select"));
    assert_eq!(field_strings(&parsed, "names"), strings(&["bash"]));
    assert!(field_strings(&parsed, "missing").is_empty());
    assert_eq!(match_names(&parsed), strings(&["bash"]));
    assert_eq!(parsed["total_tools"].as_u64(), Some(3));
    assert!(
        parsed["matches"][0].get("parameters").is_some(),
        "select mode must return callable parameter shape: {parsed}"
    );
    let properties = parsed["matches"][0]["parameters"]["properties"]
        .as_object()
        .expect("select mode must return callable properties");
    assert!(
        !properties.contains_key("source_artifacts") && properties.contains_key("command"),
        "selection must expose the callable local bash contract: {parsed}"
    );
    let rollback = run_search(&executor, json!({"names":["rollback_file_edits"]})).await;
    let properties = &rollback["matches"][0]["parameters"]["properties"];
    assert!(properties.get("receipt_id").is_none(), "{rollback}");
    assert!(
        !properties["scope"]["enum"]
            .as_array()
            .unwrap()
            .iter()
            .any(|scope| scope == "source_receipt"),
        "{rollback}"
    );
}

#[tokio::test]
async fn select_reflect_returns_normalized_observation_schema() {
    let executor = executor();
    set_visible(&executor, &["reflect", "tool_search"]);

    let parsed = run_search(&executor, json!({"names":["reflect"]})).await;

    assert_eq!(parsed["mode"].as_str(), Some("select"));
    assert_eq!(field_strings(&parsed, "names"), strings(&["reflect"]));
    assert!(field_strings(&parsed, "missing").is_empty());
    assert_eq!(match_names(&parsed), strings(&["reflect"]));
    let properties = parsed["matches"][0]["parameters"]["properties"]
        .as_object()
        .expect("reflect select result must include callable properties");
    for key in ["topic", "facet", "depth", "horizon", "source_policy"] {
        assert!(
            properties.contains_key(key),
            "reflect select result must expose `{key}`: {parsed}"
        );
    }
    assert!(
        !properties.contains_key("focus"),
        "reflect select result must not expose removed focus parameter: {parsed}"
    );
}

#[tokio::test]
async fn selecting_introspect_exposes_advanced_observation_contract() {
    let executor = executor();
    set_visible(&executor, &["introspect", "tool_search"]);

    let parsed = run_search(&executor, json!({"names":["introspect"]})).await;

    let properties = parsed["matches"][0]["parameters"]["properties"]
        .as_object()
        .expect("introspect selection must include properties");
    for field in ["artifact", "offset", "max_bytes", "source_policy", "format"] {
        assert!(
            properties.contains_key(field),
            "selection must restore introspect's `{field}` contract: {parsed}"
        );
    }
}

#[tokio::test]
async fn selecting_resident_ask_user_restores_structured_question_contract() {
    let executor = executor();
    set_visible(&executor, &["ask_user", "tool_search"]);

    let parsed = run_search(&executor, json!({"names":["ask_user"]})).await;

    let question_properties =
        parsed["matches"][0]["parameters"]["properties"]["questions"]["items"]["properties"]
            .as_object()
            .expect("ask_user selection must include question properties");
    for field in ["header", "options", "multi_select", "allow_freeform"] {
        assert!(
            question_properties.contains_key(field),
            "selection must restore ask_user's `{field}` contract: {parsed}"
        );
    }
}

#[tokio::test]
async fn select_is_case_insensitive_and_deduplicates_requested_names() {
    let executor = executor();
    set_visible(&executor, &["bash", "read_file", "tool_search"]);

    let parsed = run_search(
        &executor,
        json!({"names":["BASH", "bash", "READ_FILE", "missing_tool"]}),
    )
    .await;

    assert_eq!(
        field_strings(&parsed, "names"),
        strings(&["BASH", "READ_FILE", "missing_tool"])
    );
    assert_eq!(match_names(&parsed), strings(&["bash", "read_file"]));
    assert_eq!(
        field_strings(&parsed, "missing"),
        strings(&["missing_tool"])
    );
    assert_eq!(parsed["total_tools"].as_u64(), Some(3));
}

#[tokio::test]
async fn select_pool_is_visible_union_activatable_not_full_catalog() {
    let executor = executor();
    set_visible(&executor, &["bash", "tool_search"]);
    executor.set_current_activatable_tool_names(HashSet::from(["web_fetch".to_string()]));

    let parsed = run_search(
        &executor,
        json!({"names":["bash", "web_fetch", "read_file"]}),
    )
    .await;

    assert_eq!(match_names(&parsed), strings(&["bash", "web_fetch"]));
    assert_eq!(field_strings(&parsed, "missing"), strings(&["read_file"]));
    assert_eq!(parsed["total_tools"].as_u64(), Some(3));
}

#[tokio::test]
async fn explicit_selection_uses_the_same_visible_union_activatable_pool() {
    let executor = executor();
    set_visible(&executor, &["bash", "tool_search"]);
    executor.set_current_activatable_tool_names(HashSet::from(["web_fetch".to_string()]));

    let parsed = run_search(&executor, json!({"names":["web_fetch"]})).await;
    let names = match_names(&parsed);

    assert_eq!(parsed["mode"].as_str(), Some("select"));
    assert_eq!(parsed["total_tools"].as_u64(), Some(3));
    assert_eq!(names, strings(&["web_fetch"]));
    assert!(
        names
            .iter()
            .all(|name| matches!(name.as_str(), "bash" | "tool_search" | "web_fetch")),
        "selection must not leak tools outside visible ∪ activatable: {parsed}"
    );
}

#[tokio::test]
async fn natural_language_query_fails_without_guessing_from_the_edge_surface() {
    let executor = executor();
    set_visible(&executor, &["bash", "tool_search"]);
    executor.set_current_activatable_tool_names(HashSet::from(["web_fetch".to_string()]));

    let rejected = astra_tools::ToolExecutor::execute_with_metadata(
        &executor,
        "tool_search",
        &json!({"query":"fetch web url"}),
    )
    .await;
    assert_tool_invalid_args(&rejected);
    let result: Value = serde_json::from_str(&rejected.output).unwrap();
    assert_eq!(result["status"], "rejected");
    assert_eq!(result["executed"], false);
    assert_eq!(result["retryable"], false);
    assert!(
        result["error"]
            .as_str()
            .unwrap()
            .contains(r#"{"names":["NAME"]}"#),
        "{result}"
    );
}

#[tokio::test]
async fn mcp_schema_on_cli_local_provider_is_not_visible() {
    let executor = executor();
    set_visible(&executor, &["bash", "tool_search"]);
    let schema = json!({
        "type": "function",
        "function": {
            "name": "mcp__weather",
            "description": "Get weather for a city.",
            "parameters": {
                "type": "object",
                "properties": {"city": {"type": "string"}},
                "required": ["city"]
            }
        }
    });
    executor.set_cli_local_provider_schemas(vec![schema]);

    let hidden = run_search(&executor, json!({"names":["mcp__weather"]})).await;
    assert!(match_names(&hidden).is_empty());
    assert_eq!(
        field_strings(&hidden, "missing"),
        strings(&["mcp__weather"])
    );
    assert_eq!(hidden["total_tools"].as_u64(), Some(2));

    executor.set_current_activatable_tool_names(HashSet::from(["mcp__weather".to_string()]));
    let activatable = run_search(&executor, json!({"names":["mcp__weather"]})).await;
    assert!(
        match_names(&activatable).is_empty(),
        "MCP schemas installed on the CLI local provider must not resolve without a manager-owned runtime tool: {activatable}"
    );
    assert_eq!(
        field_strings(&activatable, "missing"),
        strings(&["mcp__weather"])
    );
    assert_eq!(activatable["total_tools"].as_u64(), Some(2));
}
