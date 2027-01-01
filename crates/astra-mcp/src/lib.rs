//! Shared MCP (Model Context Protocol) client library.
//!
//! Provides transport-agnostic MCP server connection, tool discovery,
//! schema conversion, and tool dispatch. Used by both the CLI (edge agent)
//! and the server runtime.

mod classic_sse;
mod connection;
mod error;
mod manager;
mod result_projection;
mod stdio;
mod streamable_http;
mod tools;
mod types;

pub use connection::{CallLogEntry, McpConnection};
pub use error::{
    McpError, McpToolCallError, format_json_rpc_error, format_service_error, json_rpc_error_kind,
};
pub use manager::{
    McpClientManager, McpToolCollision, McpToolCollisionSource, PreparedMcpConnection,
    PreparedMcpToolCall,
};
pub use result_projection::project_json as project_mcp_result_json;
pub use rmcp::model::Tool as McpTool;
pub use stdio::shutdown_stdio_servers;
pub use tools::{
    MAX_DESCRIPTION_LENGTH, MAX_RESULT_CONTENT_LENGTH, McpToolCallResult,
    WORKSPACE_EFFECT_METADATA_KEY, WORKSPACE_EFFECT_SETTLED_FIELD, extract_result_text,
    extract_result_text_with_limit, extract_tool_call_result_with_limit, is_dangerous_env_var,
    mcp_provider_snapshot_to_schemas_checked, mcp_resolved_provider_snapshot_to_schemas_checked,
    mcp_tool_schema_from_parts, mcp_tool_to_provider_declaration, mcp_tool_to_schema,
    mcp_tools_to_provider_snapshot, project_result_texts, sanitize_tool_name,
    tools_to_schemas_checked, workspace_effect_is_settled,
};
pub use types::{ConnectionState, McpServerConfig, RetryConfig, Transport};

/// Timeout for MCP server connection (seconds).
pub const MCP_CONNECT_TIMEOUT_SECS: u64 = 30;

/// Timeout for MCP tool calls (seconds).
pub const MCP_TOOL_CALL_TIMEOUT_SECS: u64 = 120;
