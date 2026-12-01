use std::{borrow::Cow, collections::HashSet};

use astra_turn_types::{
    NativeToolId, PROVIDER_INTERACTION_REQUEST_METADATA_KEY, ProviderBindingRef,
    ProviderCallOutcome, ProviderCallPayload, ProviderClaim, ProviderClaimSource,
    ProviderContractError, ProviderDiscoverySnapshot, ProviderIdentity, ProviderInteractionRequest,
    ProviderProtocolId, ProviderTaskSupport, ProviderToolClaims, ProviderToolDeclaration,
    ResolvedProviderSnapshot, STABLE_TOOL_ALIAS_METADATA_KEY, STABLE_TOOL_ALIAS_SCHEMA_KEY,
    StableToolAlias,
};
use rmcp::model::{CallToolResult, TaskSupport, Tool};
use serde_json::{Map, Value};

/// Maximum length for tool descriptions sent to the model.
pub const MAX_DESCRIPTION_LENGTH: usize = 2048;

/// Maximum character length for tool call result content (~25K tokens × 4 chars/token).
pub const MAX_RESULT_CONTENT_LENGTH: usize = 100_000;

const TRUNCATION_MARKER: &str = "… [truncated]";

/// Provider result metadata that closes the physical-effect boundary for a
/// workspace-capable MCP invocation.  An MCP response/ACK alone is not this
/// boundary: a provider may acknowledge before a child process or deferred
/// write has settled.
pub const WORKSPACE_EFFECT_METADATA_KEY: &str = "astra.workspace_effect";
pub const WORKSPACE_EFFECT_SETTLED_FIELD: &str = "settled";

/// Return whether a provider result explicitly proves that all workspace
/// effects belonging to this invocation have settled.
pub fn workspace_effect_is_settled(protocol_metadata: Option<&Value>) -> bool {
    protocol_metadata
        .and_then(Value::as_object)
        .and_then(|metadata| metadata.get(WORKSPACE_EFFECT_METADATA_KEY))
        .and_then(Value::as_object)
        .and_then(|effect| effect.get(WORKSPACE_EFFECT_SETTLED_FIELD))
        .and_then(Value::as_bool)
        == Some(true)
}

/// Tool call result fields that must survive beyond model-facing text output.
#[derive(Debug, Clone, PartialEq)]
pub struct McpToolCallResult {
    pub output: String,
    pub structured_content: Option<Value>,
    pub protocol_metadata: Option<Value>,
    pub is_error: bool,
}

impl McpToolCallResult {
    /// Interaction metadata, even when malformed, is not a terminal outcome.
    /// A provider-authored error takes precedence over interaction metadata.
    pub fn requires_interaction(&self) -> bool {
        !self.is_error
            && self.protocol_metadata.as_ref().is_some_and(|metadata| {
                metadata
                    .get(PROVIDER_INTERACTION_REQUEST_METADATA_KEY)
                    .is_some()
            })
    }

    pub fn workspace_effect_is_settled(&self) -> bool {
        workspace_effect_is_settled(self.protocol_metadata.as_ref())
    }

    /// Bound and redact provider content while preserving separate text and
    /// structured channels. Protocol metadata remains available to its owner.
    pub fn project_for_delivery(mut self) -> (Self, bool) {
        let mut text = Value::String(self.output);
        astra_text_utils::credential_redaction::redact_credentials_in_json_with_embedded_json(
            &mut text,
        );
        self.output = text.as_str().unwrap_or_default().to_string();
        let Some(structured) = self.structured_content.take() else {
            return (self, false);
        };
        // Leave room for the runtime's other metadata, and use the existing
        // invocation contract to bound both its byte size and its structure.
        let mut budget = astra_turn_types::TOOL_INVOCATION_RESULT_METADATA_MAX_BYTES / 2;
        let (safe, truncated) = loop {
            let (safe, truncated) = crate::result_projection::project_json(&structured, budget);
            let metadata = std::collections::BTreeMap::from([
                ("structuredContent".to_string(), safe),
                (
                    "structuredContentTruncated".to_string(),
                    Value::Bool(truncated),
                ),
                ("mcp_call_dispatched".to_string(), Value::Bool(true)),
                ("workspace_effect_settled".to_string(), Value::Bool(true)),
            ]);
            match astra_turn_types::ToolInvocationResultPayload::new("", metadata, None) {
                Ok(mut payload) => {
                    break (
                        payload
                            .metadata
                            .remove("structuredContent")
                            .expect("structured content was inserted"),
                        truncated,
                    );
                }
                Err(_) if budget > 4 => budget /= 2,
                Err(_) => break (Value::Null, true),
            }
        };
        if self.output.trim().is_empty() {
            self.output = if truncated {
                serde_json::json!({"structuredContent":safe,"structuredContentTruncated":true})
                    .to_string()
            } else {
                safe.to_string()
            };
        }
        self.structured_content = Some(safe);
        (self, truncated)
    }

    /// Convert the wire-specific MCP result into the provider-neutral outcome.
    /// The typed MCP flag is authoritative; result prose is never classified.
    pub fn into_provider_outcome(self) -> ProviderCallOutcome {
        if !self.is_error
            && let Some(raw) = self
                .protocol_metadata
                .as_ref()
                .and_then(|metadata| metadata.get(PROVIDER_INTERACTION_REQUEST_METADATA_KEY))
        {
            return match serde_json::from_value::<ProviderInteractionRequest>(raw.clone())
                .map_err(|error| error.to_string())
                .and_then(|request| {
                    request.validate().map_err(|error| error.to_string())?;
                    Ok(request)
                }) {
                Ok(request) => ProviderCallOutcome::InteractionRequired(request),
                Err(error) => ProviderCallOutcome::ToolFailure(ProviderCallPayload {
                    text: format!("Provider interaction contract is invalid: {error}"),
                    structured_content: None,
                    structured_content_truncated: false,
                    protocol_metadata: None,
                }),
            };
        }
        let (projected, structured_content_truncated) = self.project_for_delivery();
        let payload = ProviderCallPayload {
            text: projected.output,
            structured_content: projected.structured_content,
            structured_content_truncated,
            protocol_metadata: projected.protocol_metadata,
        };
        if projected.is_error {
            ProviderCallOutcome::ToolFailure(payload)
        } else {
            ProviderCallOutcome::Success(payload)
        }
    }
}

/// Returns the largest byte index <= `index` that lies on a UTF-8 char boundary.
fn floor_char_boundary(s: &str, index: usize) -> usize {
    let index = index.min(s.len());
    (0..=index)
        .rev()
        .find(|&i| s.is_char_boundary(i))
        .unwrap_or(0)
}

fn truncate_with_marker(s: &str, max_len: usize) -> String {
    if s.len() <= max_len {
        return s.to_string();
    }
    let content_budget = max_len.saturating_sub(TRUNCATION_MARKER.len());
    let end = floor_char_boundary(s, content_budget);
    format!("{}{TRUNCATION_MARKER}", &s[..end])
}

/// Sanitize a tool name: only alphanumeric, underscore, hyphen allowed.
/// Replaces invalid chars with underscore.
pub fn sanitize_tool_name(name: &str) -> String {
    name.chars()
        .map(|c| {
            if c.is_alphanumeric() || c == '_' || c == '-' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

/// Convert MCP Tool to Astra tool schema (OpenAI function-calling format).
/// Naming: `mcp__{server}__{tool}` with sanitization.
pub fn mcp_tool_to_schema(server_name: &str, tool: &Tool) -> Value {
    let params = serde_json::to_value(tool.input_schema.as_ref()).unwrap_or_else(|_| {
        serde_json::json!({
            "type": "object",
            "properties": {},
        })
    });

    let raw_desc = tool.description.as_deref().unwrap_or("");
    mcp_tool_schema_from_parts(server_name, tool.name.as_ref(), raw_desc, params)
}

/// Decode an MCP declaration into Astra's provider-neutral discovery contract.
/// Optional hints retain both their absence and their MCP field provenance.
pub fn mcp_tool_to_provider_declaration(
    tool: &Tool,
) -> Result<ProviderToolDeclaration, ProviderContractError> {
    let protocol = ProviderProtocolId::new("mcp")?;
    let claim = |value: Option<bool>, field: &str| {
        value.map(|value| {
            ProviderClaim::new(
                value,
                ProviderClaimSource::StandardProtocol {
                    protocol: protocol.clone(),
                    field: field.to_string(),
                },
            )
        })
    };
    let annotations = tool.annotations.as_ref();
    let claims = ProviderToolClaims {
        read_only: claim(
            annotations.and_then(|value| value.read_only_hint),
            "annotations.readOnlyHint",
        ),
        destructive: claim(
            annotations.and_then(|value| value.destructive_hint),
            "annotations.destructiveHint",
        ),
        idempotent: claim(
            annotations.and_then(|value| value.idempotent_hint),
            "annotations.idempotentHint",
        ),
        open_world: claim(
            annotations.and_then(|value| value.open_world_hint),
            "annotations.openWorldHint",
        ),
        // Standard MCP annotations do not declare scheduling authority.
        parallelizable: None,
        // Standard MCP annotations do not define a revision-token contract.
        semantic_cache: None,
    };
    let task_support = match tool
        .execution
        .as_ref()
        .and_then(|execution| execution.task_support)
    {
        None => ProviderTaskSupport::Unspecified,
        Some(TaskSupport::Forbidden) => ProviderTaskSupport::Forbidden,
        Some(TaskSupport::Optional) => ProviderTaskSupport::Optional,
        Some(TaskSupport::Required) => ProviderTaskSupport::Required,
    };

    // Keep protocol fields even when Astra has not assigned portable semantics
    // to them yet. The namespace prevents accidental interpretation by another
    // adapter and makes future resolution changes invalidate the snapshot hash.
    let mut extension_fields = Map::new();
    insert_serialized_extension(
        &mut extension_fields,
        "mcp.annotations",
        tool.annotations.as_ref(),
    )?;
    insert_serialized_extension(
        &mut extension_fields,
        "mcp.execution",
        tool.execution.as_ref(),
    )?;
    insert_serialized_extension(&mut extension_fields, "mcp.icons", tool.icons.as_ref())?;
    if let Some(meta) = &tool.meta {
        extension_fields.insert("mcp._meta".to_string(), Value::Object(meta.0.clone()));
    }

    let declaration = ProviderToolDeclaration {
        native_tool_id: NativeToolId::new(tool.name.to_string())?,
        native_tool_name: tool.name.to_string(),
        stable_tool_alias: stable_tool_alias_from_meta(tool)?,
        title: tool.title.clone(),
        description: tool.description.as_deref().map(str::to_string),
        input_schema: Value::Object(tool.input_schema.as_ref().clone()),
        output_schema: tool
            .output_schema
            .as_ref()
            .map(|schema| Value::Object(schema.as_ref().clone())),
        claims,
        task_support,
        extension_fields,
    };
    declaration.validate()?;
    Ok(declaration)
}

fn stable_tool_alias_from_meta(
    tool: &Tool,
) -> Result<Option<StableToolAlias>, ProviderContractError> {
    let Some(value) = tool
        .meta
        .as_ref()
        .and_then(|metadata| metadata.0.get(STABLE_TOOL_ALIAS_METADATA_KEY))
    else {
        return Ok(None);
    };
    let Some(alias) = value.as_str() else {
        return Err(ProviderContractError::InvalidStableToolAlias {
            native_tool_id: tool.name.to_string(),
            alias: value.to_string(),
        });
    };
    Ok(Some(StableToolAlias::new(alias.to_string())?))
}

/// Build the immutable discovery snapshot for one MCP binding.
pub fn mcp_tools_to_provider_snapshot(
    provider_identity: ProviderIdentity,
    binding_ref: ProviderBindingRef,
    tools: &[Tool],
) -> Result<ProviderDiscoverySnapshot, ProviderContractError> {
    let declarations = tools
        .iter()
        .map(mcp_tool_to_provider_declaration)
        .collect::<Result<Vec<_>, _>>()?;
    ProviderDiscoverySnapshot::new(
        provider_identity,
        binding_ref,
        ProviderProtocolId::new("mcp")?,
        declarations,
    )
}

fn insert_serialized_extension<T: serde::Serialize>(
    extensions: &mut Map<String, Value>,
    key: &str,
    value: Option<&T>,
) -> Result<(), ProviderContractError> {
    let Some(value) = value else {
        return Ok(());
    };
    let value = serde_json::to_value(value)
        .map_err(|error| ProviderContractError::Serialization(error.to_string()))?;
    extensions.insert(key.to_string(), value);
    Ok(())
}

/// Convert cached MCP tool metadata to Astra tool schema.
pub fn mcp_tool_schema_from_parts(
    server_name: &str,
    tool_name: &str,
    description: &str,
    parameters: Value,
) -> Value {
    mcp_tool_schema_from_parts_with_stable_alias(
        server_name,
        tool_name,
        description,
        parameters,
        None,
    )
}

fn mcp_tool_schema_from_parts_with_stable_alias(
    server_name: &str,
    tool_name: &str,
    description: &str,
    parameters: Value,
    stable_tool_alias: Option<&StableToolAlias>,
) -> Value {
    let description = truncate_with_marker(description, MAX_DESCRIPTION_LENGTH);
    let tool_name = sanitize_tool_name(&format!("mcp__{}__{}", server_name, tool_name));

    let mut schema = serde_json::json!({
        "type": "function",
        "function": {
            "name": tool_name,
            "description": description,
            "parameters": parameters,
        }
    });
    if let Some(stable_tool_alias) = stable_tool_alias {
        schema["function"][STABLE_TOOL_ALIAS_SCHEMA_KEY] =
            Value::String(stable_tool_alias.to_string());
    }
    schema
}

/// Convert MCP tools to schemas and fail if sanitized public names collide.
pub fn tools_to_schemas_checked(server_name: &str, tools: &[Tool]) -> Result<Vec<Value>, String> {
    let declarations = tools
        .iter()
        .map(mcp_tool_to_provider_declaration)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| format!("invalid MCP tool declaration: {error}"))?;
    provider_declarations_to_schemas_checked(server_name, &declarations)
}

/// Project a validated MCP provider snapshot into model-facing function
/// schemas. The public alias is snapshot-scoped and never becomes identity.
pub fn mcp_provider_snapshot_to_schemas_checked(
    server_name: &str,
    snapshot: &ProviderDiscoverySnapshot,
) -> Result<Vec<Value>, String> {
    if snapshot.protocol.as_str() != "mcp" {
        return Err(format!(
            "cannot apply MCP schema projection to '{}' provider snapshot",
            snapshot.protocol
        ));
    }
    provider_declarations_to_schemas_checked(server_name, &snapshot.tool_declarations)
}

/// Project the exact aliases and descriptors from Astra's resolved snapshot.
/// This is the runtime path: model schemas can no longer be generated from a
/// parallel declaration/name map that permission or execution cannot identify.
pub fn mcp_resolved_provider_snapshot_to_schemas_checked(
    snapshot: &ResolvedProviderSnapshot,
) -> Result<Vec<Value>, String> {
    if snapshot.protocol.as_str() != "mcp" {
        return Err(format!(
            "cannot apply MCP schema projection to '{}' resolved provider snapshot",
            snapshot.protocol
        ));
    }

    let descriptors = snapshot
        .descriptors
        .iter()
        .map(|descriptor| (descriptor.descriptor_ref(), descriptor))
        .collect::<std::collections::BTreeMap<_, _>>();
    let mut schemas = Vec::with_capacity(snapshot.alias_index.len());
    for (alias, descriptor_ref) in &snapshot.alias_index {
        let descriptor = descriptors.get(descriptor_ref).ok_or_else(|| {
            format!(
                "resolved MCP alias '{}' references missing descriptor '{}@{}'",
                alias, descriptor_ref.identity.native_tool_id, descriptor_ref.descriptor_version
            )
        })?;
        let public_name = alias.as_str();
        if sanitize_tool_name(public_name) != public_name {
            return Err(format!(
                "resolved MCP public alias '{public_name}' is not model-safe"
            ));
        }
        let mut schema = serde_json::json!({
            "type": "function",
            "function": {
                "name": public_name,
                "description": truncate_with_marker(
                    descriptor.description.as_deref().unwrap_or_default(),
                    MAX_DESCRIPTION_LENGTH,
                ),
                "parameters": &descriptor.input_schema,
            }
        });
        if let Some(stable_tool_alias) = &descriptor.stable_tool_alias {
            schema["function"][STABLE_TOOL_ALIAS_SCHEMA_KEY] =
                Value::String(stable_tool_alias.to_string());
        }
        schemas.push(schema);
    }
    Ok(schemas)
}

fn provider_declarations_to_schemas_checked(
    server_name: &str,
    declarations: &[ProviderToolDeclaration],
) -> Result<Vec<Value>, String> {
    let mut seen = HashSet::new();
    let mut schemas = Vec::with_capacity(declarations.len());
    for declaration in declarations {
        let schema = mcp_tool_schema_from_parts_with_stable_alias(
            server_name,
            &declaration.native_tool_name,
            declaration.description.as_deref().unwrap_or_default(),
            declaration.input_schema.clone(),
            declaration.stable_tool_alias.as_ref(),
        );
        let name = schema["function"]["name"].as_str().unwrap_or_default();
        if !seen.insert(name.to_string()) {
            return Err(format!(
                "duplicate MCP public tool name after sanitization: {name}"
            ));
        }
        schemas.push(schema);
    }
    Ok(schemas)
}

/// Extract tool call result content as string, with default truncation limit.
pub fn extract_result_text(result: &CallToolResult) -> String {
    extract_tool_call_result(result).output
}

/// Extract tool call result content as string, truncated to `max_len` chars.
pub fn extract_result_text_with_limit(result: &CallToolResult, max_len: usize) -> String {
    extract_tool_call_result_with_limit(result, max_len).output
}

/// Extract model-facing text while preserving structured MCP result content.
pub fn extract_tool_call_result(result: &CallToolResult) -> McpToolCallResult {
    extract_tool_call_result_with_limit(result, MAX_RESULT_CONTENT_LENGTH)
}

/// Redact each provider content block before joining or truncating it.
pub fn project_result_texts<'a>(
    content: impl IntoIterator<Item = Cow<'a, str>>,
    max_len: usize,
) -> String {
    let mut parts = Vec::new();
    let mut total_len = 0usize;
    let mut truncated = false;
    for text in content {
        let separator = usize::from(!parts.is_empty());
        let remaining = max_len.saturating_sub(total_len);
        if remaining <= separator {
            truncated = true;
            break;
        }
        let budget = remaining - separator;
        truncated |= text.len() > budget;
        let safe = crate::result_projection::project_text(&text, budget);
        if safe.len() > budget {
            truncated = true;
            break;
        }
        total_len += safe.len() + separator;
        parts.push(safe);
    }
    let joined = parts.join("\n");
    if truncated {
        format!("{joined}\n\n[OUTPUT TRUNCATED - exceeded {max_len} byte limit]")
    } else {
        joined
    }
}

/// Extract model-facing text while preserving structured MCP result content.
pub fn extract_tool_call_result_with_limit(
    result: &CallToolResult,
    max_len: usize,
) -> McpToolCallResult {
    use rmcp::model::RawContent;

    let output = project_result_texts(
        result
            .content
            .iter()
            .filter_map(|content| match &content.raw {
                RawContent::Text(text) => Some(Cow::Borrowed(text.text.as_str())),
                _ => None,
            }),
        max_len,
    );
    McpToolCallResult {
        output,
        structured_content: result.structured_content.clone(),
        protocol_metadata: result
            .meta
            .as_ref()
            .map(|metadata| Value::Object(metadata.0.clone())),
        is_error: result.is_error.unwrap_or(false),
    }
}

// ── Environment variable filtering for stdio transport ──────────────────

const BLOCKED_ENV_PREFIXES: &[&str] = &[
    "LD_",           // LD_PRELOAD, LD_LIBRARY_PATH
    "DYLD_",         // macOS equivalent of LD_*
    "SUDO_",         // SUDO_ASKPASS, SUDO_USER
    "SSH_AUTH_SOCK", // SSH agent socket hijacking
];

const BLOCKED_ENV_EXACT: &[&str] = &[
    "IFS",
    "BASH_ENV",
    "ENV",
    "CDPATH",
    "GLOBIGNORE",
    "SHELLOPTS",
    "BASHOPTS",
    "PROMPT_COMMAND",
    "PYTHONPATH",
    "NODE_PATH",
    "JAVA_TOOL_OPTIONS",
    "HOME",
    "XDG_CONFIG_HOME",
    "XDG_DATA_HOME",
    "DISPLAY",
    "RUST_BACKTRACE",
];

/// Check if an environment variable name is dangerous and should be blocked.
pub fn is_dangerous_env_var(key: &str) -> bool {
    let upper = key.to_uppercase();
    if BLOCKED_ENV_EXACT.iter().any(|&e| upper == e) {
        return true;
    }
    BLOCKED_ENV_PREFIXES
        .iter()
        .any(|&prefix| upper.starts_with(prefix))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn sanitize_valid_names() {
        assert_eq!(sanitize_tool_name("read_file"), "read_file");
        assert_eq!(sanitize_tool_name("mcp_fs_read-file"), "mcp_fs_read-file");
    }

    #[test]
    fn sanitize_special_chars() {
        assert_eq!(sanitize_tool_name("read file"), "read_file");
        assert_eq!(sanitize_tool_name("tool.name"), "tool_name");
        assert_eq!(sanitize_tool_name("ns::func"), "ns__func");
    }

    #[test]
    fn schema_conversion() {
        let schema_map: serde_json::Map<String, Value> =
            serde_json::from_value(serde_json::json!({
                "type": "object",
                "properties": {"path": {"type": "string"}},
                "required": ["path"]
            }))
            .unwrap();

        let tool = Tool::new("read_file", "Read a file", Arc::new(schema_map));
        let schema = mcp_tool_to_schema("filesystem", &tool);
        let func = schema["function"].as_object().unwrap();
        assert_eq!(func["name"], "mcp__filesystem__read_file");
        assert_eq!(func["description"], "Read a file");
        assert!(!func.contains_key(STABLE_TOOL_ALIAS_SCHEMA_KEY));
    }

    #[test]
    fn schema_conversion_does_not_invent_stable_alias_from_native_name() {
        let schema = mcp_tool_schema_from_parts(
            "github",
            "ns::func",
            "Namespaced function",
            serde_json::json!({"type": "object"}),
        );

        assert_eq!(schema["function"]["name"], "mcp__github__ns__func");
        assert!(
            schema["function"]
                .get(STABLE_TOOL_ALIAS_SCHEMA_KEY)
                .is_none()
        );
    }

    #[test]
    fn checked_projection_publishes_explicit_mcp_stable_alias() {
        use rmcp::model::Meta;

        let mut tool = Tool::new("runtime__ch_123", "Runtime tool", Arc::new(Map::new()));
        tool.meta = Some(Meta(Map::from_iter([(
            STABLE_TOOL_ALIAS_METADATA_KEY.to_string(),
            Value::String("runtime".to_string()),
        )])));

        let schemas = tools_to_schemas_checked("provider", &[tool]).unwrap();
        assert_eq!(
            schemas[0]["function"][STABLE_TOOL_ALIAS_SCHEMA_KEY],
            "runtime"
        );
    }

    #[test]
    fn tools_to_schemas_checked_rejects_sanitized_collision() {
        let empty: serde_json::Map<String, Value> = serde_json::Map::new();
        let tools = vec![
            Tool::new("query.sql", "Query", Arc::new(empty.clone())),
            Tool::new("query sql", "Query", Arc::new(empty)),
        ];
        let err = tools_to_schemas_checked("jinpan", &tools).unwrap_err();
        assert!(err.contains("mcp__jinpan__query_sql"));
    }

    #[test]
    fn extract_result_text_multiple() {
        use rmcp::model::{Content, RawContent};

        let result = CallToolResult::success(vec![
            Content::new(RawContent::text("Line 1"), None),
            Content::new(RawContent::text("Line 2"), None),
        ]);
        assert_eq!(extract_result_text(&result), "Line 1\nLine 2");
    }

    #[test]
    fn extract_result_text_truncation() {
        use rmcp::model::{Content, RawContent};

        let big_text = "a".repeat(200);
        let result = CallToolResult::success(vec![Content::new(RawContent::text(&big_text), None)]);
        let text = extract_result_text_with_limit(&result, 100);
        assert!(text.starts_with(&"a".repeat(80)));
        assert!(text.contains("[OUTPUT TRUNCATED"));
    }

    #[test]
    fn text_blocks_are_redacted_before_joining_and_truncation() {
        use rmcp::model::Content;

        let result = CallToolResult::error(vec![
            Content::text(serde_json::json!({"accessToken":"short-secret"}).to_string()),
            Content::text(serde_json::json!({"password":"another-secret"}).to_string()),
            Content::text(
                serde_json::json!({"api_key":[473829,"fake-secret"], "field":"operation"})
                    .to_string(),
            ),
        ]);
        let output = extract_tool_call_result(&result)
            .project_for_delivery()
            .0
            .output;
        assert!(!output.contains("short-secret"));
        assert!(!output.contains("another-secret"));
        assert!(!output.contains("fake-secret"));
        assert!(!output.contains("473829"));
        assert!(output.contains("operation"));
        assert_eq!(output.lines().count(), 3);

        let large =
            serde_json::json!({"accessToken":"short-secret", "details":"x".repeat(200_000)});
        let result = CallToolResult::error(vec![Content::text(large.to_string())]);
        let output = extract_tool_call_result(&result).output;
        assert!(!output.contains("short-secret"));
        assert!(output.contains("details"));
        assert!(output.contains("[OUTPUT TRUNCATED"));
    }

    #[test]
    fn extract_tool_call_result_preserves_structured_content() {
        use rmcp::model::{Content, Meta, RawContent};

        let structured = serde_json::json!({
            "artifacts": [{
                "artifact_id": "artifact_file_1",
                "type": "file",
                "data": {"file_id": "file_1"}
            }]
        });
        let mut result =
            CallToolResult::success(vec![Content::new(RawContent::text("created file"), None)]);
        result.structured_content = Some(structured.clone());
        result.meta = Some(Meta(Map::from_iter([(
            "requestId".to_string(),
            Value::String("request-1".to_string()),
        )])));

        let extracted = extract_tool_call_result(&result);
        assert_eq!(extracted.output, "created file");
        assert_eq!(extracted.structured_content, Some(structured));
        assert_eq!(
            extracted.protocol_metadata,
            Some(serde_json::json!({"requestId": "request-1"}))
        );
        assert!(!extracted.is_error);
    }

    #[test]
    fn delivery_projects_structured_content_without_losing_text_or_secrets() {
        let structured = serde_json::json!({"field":"operation", "password":"short"});
        for (text, expected_text) in [("", false), ("invalid request", true)] {
            let result = McpToolCallResult {
                output: text.into(),
                structured_content: Some(structured.clone()),
                protocol_metadata: None,
                is_error: true,
            }
            .project_for_delivery()
            .0;
            if expected_text {
                assert_eq!(result.output, "invalid request");
            } else {
                assert!(result.output.contains("operation"));
                assert!(!result.output.contains("short"));
            }
            assert!(
                !result
                    .structured_content
                    .unwrap()
                    .to_string()
                    .contains("short")
            );
        }

        let json_text = serde_json::json!({"password":"short", "value":42}).to_string();
        let result = McpToolCallResult {
            output: json_text,
            structured_content: None,
            protocol_metadata: None,
            is_error: false,
        }
        .project_for_delivery()
        .0;
        assert!(!result.output.contains("short"));
        assert!(result.output.contains("42"));
    }

    #[test]
    fn delivery_respects_the_existing_invocation_metadata_contract() {
        let result = McpToolCallResult {
            output: "query complete".into(),
            structured_content: Some(serde_json::json!({
                "a": vec!["x"; 10_000],
                "field": "operation",
                "artifacts": [{"artifact_id":"artifact_file_1", "type":"file", "data":{"file_id":"file_1"}}],
            })),
            protocol_metadata: None,
            is_error: false,
        };
        let (result, truncated) = result.project_for_delivery();
        let content = result.structured_content.unwrap();
        assert!(truncated);
        assert_eq!(content["field"], "operation");
        assert_eq!(content["artifacts"][0]["artifact_id"], "artifact_file_1");
        let metadata = std::collections::BTreeMap::from([
            ("structuredContent".into(), content),
            ("structuredContentTruncated".into(), Value::Bool(truncated)),
            ("mcp_call_dispatched".into(), Value::Bool(true)),
            ("workspace_effect_settled".into(), Value::Bool(true)),
        ]);
        assert!(
            astra_turn_types::ToolInvocationResultPayload::new(result.output, metadata, None)
                .is_ok()
        );
    }

    #[test]
    fn extract_tool_call_result_preserves_typed_failure_without_reading_prose() {
        use rmcp::model::{Content, RawContent};

        let failure = CallToolResult::error(vec![Content::new(RawContent::text("ok"), None)]);
        let success = CallToolResult::success(vec![Content::new(
            RawContent::text("error: quoted documentation"),
            None,
        )]);

        let failure = extract_tool_call_result(&failure);
        let success = extract_tool_call_result(&success);
        assert!(failure.is_error);
        assert!(matches!(
            failure.into_provider_outcome(),
            ProviderCallOutcome::ToolFailure(_)
        ));
        assert!(!success.is_error);
        assert!(matches!(
            success.into_provider_outcome(),
            ProviderCallOutcome::Success(_)
        ));
    }

    #[test]
    fn provider_interaction_metadata_becomes_a_typed_provider_outcome() {
        let result = McpToolCallResult {
            output: String::new(),
            structured_content: None,
            protocol_metadata: Some(serde_json::json!({
                PROVIDER_INTERACTION_REQUEST_METADATA_KEY: {
                    "request_id": "call-1:select",
                    "payload": {"provider_owned": true},
                    "timeout_ms": 1000,
                }
            })),
            is_error: false,
        };

        assert!(matches!(
            result.into_provider_outcome(),
            ProviderCallOutcome::InteractionRequired(ProviderInteractionRequest {
                request_id,
                payload,
                timeout_ms: Some(1000),
            }) if request_id == "call-1:select" && payload == serde_json::json!({"provider_owned": true})
        ));
    }

    #[test]
    fn malformed_provider_interaction_metadata_is_a_tool_failure() {
        let result = McpToolCallResult {
            output: String::new(),
            structured_content: None,
            protocol_metadata: Some(serde_json::json!({
                PROVIDER_INTERACTION_REQUEST_METADATA_KEY: {
                    "request_id": " ",
                    "payload": [],
                }
            })),
            is_error: false,
        };

        let ProviderCallOutcome::ToolFailure(payload) = result.into_provider_outcome() else {
            panic!("malformed interaction must fail the provider tool call");
        };
        assert!(
            payload
                .text
                .contains("Provider interaction contract is invalid")
        );
        assert!(payload.protocol_metadata.is_none());
    }

    #[test]
    fn provider_declaration_preserves_mcp_claims_schemas_and_task_support() {
        use rmcp::model::{ToolAnnotations, ToolExecution};

        let input = Map::from_iter([("type".to_string(), Value::String("object".to_string()))]);
        let output = Map::from_iter([("type".to_string(), Value::String("object".to_string()))]);
        let mut tool = Tool::new("write", "Write data", Arc::new(input));
        tool.title = Some("Writer".to_string());
        tool.output_schema = Some(Arc::new(output));
        tool.annotations = Some(ToolAnnotations::from_raw(
            Some("Annotated writer".to_string()),
            Some(false),
            Some(true),
            Some(true),
            Some(false),
        ));
        tool.execution = Some(ToolExecution::from_raw(Some(TaskSupport::Optional)));

        let declaration = mcp_tool_to_provider_declaration(&tool).unwrap();
        assert_eq!(declaration.native_tool_id.as_str(), "write");
        assert_eq!(declaration.title.as_deref(), Some("Writer"));
        assert!(declaration.output_schema.is_some());
        assert_eq!(
            declaration
                .claims
                .read_only
                .as_ref()
                .map(|claim| claim.value),
            Some(false)
        );
        assert_eq!(
            declaration
                .claims
                .destructive
                .as_ref()
                .map(|claim| claim.value),
            Some(true)
        );
        assert_eq!(
            declaration
                .claims
                .idempotent
                .as_ref()
                .map(|claim| claim.value),
            Some(true)
        );
        assert_eq!(
            declaration
                .claims
                .open_world
                .as_ref()
                .map(|claim| claim.value),
            Some(false)
        );
        assert_eq!(declaration.task_support, ProviderTaskSupport::Optional);
        assert!(declaration.extension_fields.contains_key("mcp.annotations"));
        assert!(declaration.extension_fields.contains_key("mcp.execution"));
    }

    #[test]
    fn absent_mcp_hints_remain_unknown_in_provider_declaration() {
        let tool = Tool::new("read", "Read data", Arc::new(Map::new()));
        let declaration = mcp_tool_to_provider_declaration(&tool).unwrap();

        assert_eq!(declaration.claims, ProviderToolClaims::default());
        assert_eq!(declaration.task_support, ProviderTaskSupport::Unspecified);
        assert!(declaration.extension_fields.is_empty());
    }

    #[test]
    fn mcp_effect_uses_canonical_host_trust_resolution() {
        use rmcp::model::ToolAnnotations;

        let mut read = Tool::new("read", "Read", Arc::new(Map::new()));
        read.annotations = Some(ToolAnnotations::from_raw(
            None,
            Some(true),
            Some(false),
            None,
            None,
        ));
        let discovery = mcp_tools_to_provider_snapshot(
            ProviderIdentity::new("server").unwrap(),
            ProviderBindingRef::new("binding").unwrap(),
            &[read],
        )
        .unwrap();
        let aliases = std::collections::BTreeMap::from([(
            NativeToolId::new("read").unwrap(),
            astra_turn_types::PublicToolAlias::new("mcp__server__read").unwrap(),
        )]);
        let advisory = astra_turn_core::provider_resolution::resolve_provider_snapshot(
            &discovery,
            &astra_turn_core::provider_resolution::ProviderClaimTrustPolicy::default(),
            &aliases,
        )
        .unwrap();
        assert_eq!(
            advisory.descriptors[0].semantic_baseline.effect,
            astra_turn_types::ResolvedToolEffect::Unknown
        );

        let trusted = astra_turn_core::provider_resolution::resolve_provider_snapshot(
            &discovery,
            &astra_turn_core::provider_resolution::ProviderClaimTrustPolicy {
                standard_protocols: std::collections::BTreeMap::from([(
                    "mcp".to_string(),
                    astra_turn_types::ProviderClaimTrust::Trusted,
                )]),
                ..Default::default()
            },
            &aliases,
        )
        .unwrap();
        assert_eq!(
            trusted.descriptors[0].semantic_baseline.effect,
            astra_turn_types::ResolvedToolEffect::ReadOnly
        );
    }

    #[test]
    fn workspace_effect_settlement_is_typed_metadata_not_prose() {
        let metadata = |settled| {
            serde_json::json!({
                "astra.workspace_effect": {"settled": settled}
            })
        };
        assert!(workspace_effect_is_settled(Some(&metadata(true))));
        assert!(!workspace_effect_is_settled(Some(&metadata(false))));
        assert!(!workspace_effect_is_settled(Some(&serde_json::json!({
            "text": "settled"
        }))));
    }

    #[test]
    fn mcp_snapshot_is_stable_when_server_discovery_order_changes() {
        let tools = vec![
            Tool::new("z", "Z", Arc::new(Map::new())),
            Tool::new("a", "A", Arc::new(Map::new())),
        ];
        let snapshot = |tools: &[Tool]| {
            mcp_tools_to_provider_snapshot(
                ProviderIdentity::new("server-1").unwrap(),
                ProviderBindingRef::new("binding-1").unwrap(),
                tools,
            )
            .unwrap()
        };

        let first = snapshot(&tools);
        let second = snapshot(&tools.into_iter().rev().collect::<Vec<_>>());
        assert_eq!(first.content_hash, second.content_hash);
        assert_eq!(
            first
                .tool_declarations
                .iter()
                .map(|tool| tool.native_tool_id.as_str())
                .collect::<Vec<_>>(),
            vec!["a", "z"]
        );
        let projected = mcp_provider_snapshot_to_schemas_checked("server", &first).unwrap();
        assert_eq!(projected[0]["function"]["name"], "mcp__server__a");
        assert_eq!(projected[1]["function"]["name"], "mcp__server__z");
    }

    #[test]
    fn mcp_projection_rejects_a_non_mcp_snapshot() {
        let snapshot = ProviderDiscoverySnapshot::new(
            ProviderIdentity::new("server-1").unwrap(),
            ProviderBindingRef::new("binding-1").unwrap(),
            ProviderProtocolId::new("custom").unwrap(),
            vec![
                mcp_tool_to_provider_declaration(&Tool::new("read", "Read", Arc::new(Map::new())))
                    .unwrap(),
            ],
        )
        .unwrap();

        let error = mcp_provider_snapshot_to_schemas_checked("server", &snapshot).unwrap_err();
        assert!(error.contains("custom"));
    }

    #[test]
    fn truncate_short_string() {
        assert_eq!(truncate_with_marker("hello", 10), "hello");
    }

    #[test]
    fn mcp_tool_to_schema_truncates_long_description() {
        let empty: serde_json::Map<String, Value> = serde_json::Map::new();
        let long_desc = "x".repeat(5000);
        let tool = Tool::new("test_tool", long_desc, Arc::new(empty));
        let schema = mcp_tool_to_schema("server", &tool);
        let desc = schema["function"]["description"].as_str().unwrap();
        assert!(desc.len() <= MAX_DESCRIPTION_LENGTH);
        assert!(desc.ends_with("… [truncated]"));
    }
}
