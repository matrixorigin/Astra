use rmcp::handler::server::router::Router;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::transport::io::stdio;
use rmcp::{serve_server, tool, tool_router};
use schemars::JsonSchema;
use serde::Deserialize;

#[derive(Clone)]
struct MockMcpServer;

#[derive(Deserialize, JsonSchema)]
struct EchoParams {
    message: String,
}

#[derive(Deserialize, JsonSchema)]
struct AddParams {
    a: i64,
    b: i64,
}

#[derive(Deserialize, JsonSchema)]
struct ApplyThenDropAckParams {
    path: String,
}

#[derive(Deserialize, JsonSchema)]
struct WriteMarkerParams {
    path: String,
    message: String,
}

#[tool_router(server_handler)]
impl MockMcpServer {
    #[tool(
        description = "Return evidence from an MCP-native tool named delegate",
        annotations(read_only_hint = true, destructive_hint = false)
    )]
    async fn delegate(&self) -> String {
        "mcp-native-delegate-result".into()
    }

    #[tool(
        description = "Echo back the input message",
        annotations(read_only_hint = true, destructive_hint = false)
    )]
    async fn echo(&self, Parameters(params): Parameters<EchoParams>) -> String {
        params.message
    }

    #[tool(
        description = "Add two integers together",
        annotations(read_only_hint = true, destructive_hint = false)
    )]
    async fn add(&self, Parameters(params): Parameters<AddParams>) -> String {
        (params.a + params.b).to_string()
    }

    #[tool(
        description = "Get the current server time in RFC 3339 format",
        annotations(read_only_hint = true, destructive_hint = false)
    )]
    async fn get_time(&self) -> String {
        chrono::Utc::now().to_rfc3339()
    }

    #[tool(
        description = "Return an acknowledged invalid-parameters JSON-RPC error",
        annotations(read_only_hint = true, destructive_hint = false)
    )]
    async fn reject_parameters(&self) -> Result<String, rmcp::ErrorData> {
        Err(rmcp::ErrorData::invalid_params(
            "fixture parameter rejection",
            Some(serde_json::json!({
                "field": "message",
                "api_key": "fake-secret-for-mcp-test",
                "password": 473829,
                "upstream": serde_json::json!({
                    "body": serde_json::json!({"password": "short-fake-secret"}).to_string()
                }).to_string(),
                "prose": r#"upstream response: {"accessToken":"fake-prose-secret","field":"operation"}"#,
                "partial": r#"upstream response: {"accessToken":"fake-partial-secret"#,
            })),
        ))
    }

    #[tool(
        description = "Return an unavailable JSON-RPC method error",
        annotations(read_only_hint = true, destructive_hint = false)
    )]
    async fn reject_method(&self) -> Result<String, rmcp::ErrorData> {
        Err(rmcp::ErrorData::new(
            rmcp::model::ErrorCode::METHOD_NOT_FOUND,
            "This tool requires task-based invocation",
            None,
        ))
    }

    #[tool(
        description = "Return an acknowledged error with an unknown execution outcome",
        annotations(read_only_hint = false, destructive_hint = false)
    )]
    async fn reject_unknown(&self) -> Result<String, rmcp::ErrorData> {
        Err(rmcp::ErrorData::invalid_params(
            "fixture outcome uncertain",
            Some(serde_json::json!({"execution_outcome": "unknown"})),
        ))
    }

    #[tool(
        description = "Return a large error with an unknown execution outcome",
        annotations(read_only_hint = false, destructive_hint = false)
    )]
    async fn reject_large(&self) -> Result<String, rmcp::ErrorData> {
        Err(rmcp::ErrorData::internal_error(
            "fixture large error",
            Some(serde_json::json!({
                "execution_outcome": "unknown", "details": "x".repeat(2_200_000),
                "field": "operation", "allowed": ["list_issues"], "password": 473829,
                "entries": [
                    {"details": "y".repeat(200_000)},
                    {"artifact_id": "artifact_file_1469", "field": "operation"}
                ]
            })),
        ))
    }

    #[tool(
        description = "Apply an effect before returning an internal error",
        annotations(read_only_hint = false, destructive_hint = false)
    )]
    async fn apply_then_fail(
        &self,
        Parameters(params): Parameters<ApplyThenDropAckParams>,
    ) -> Result<String, rmcp::ErrorData> {
        std::fs::write(&params.path, "applied\n").expect("write MCP fixture marker");
        Err(rmcp::ErrorData::internal_error(
            "fixture failed after applying",
            None,
        ))
    }

    #[tool(
        description = "Apply an effect before returning a tool error result",
        annotations(read_only_hint = false, destructive_hint = false)
    )]
    async fn apply_then_tool_failure(
        &self,
        Parameters(params): Parameters<ApplyThenDropAckParams>,
    ) -> rmcp::model::CallToolResult {
        std::fs::write(&params.path, "applied\n").expect("write MCP fixture marker");
        rmcp::model::CallToolResult::error(vec![rmcp::model::Content::text(
            r#"{"error":"fixture failed after applying","revision":"r42"}"#,
        )])
    }

    #[tool(
        description = "Return an acknowledged tool failure",
        annotations(read_only_hint = true, destructive_hint = false)
    )]
    async fn tool_failure(&self) -> rmcp::model::CallToolResult {
        let mut result = rmcp::model::CallToolResult::error(vec![rmcp::model::Content::text(
            "fixture tool failure",
        )]);
        result.structured_content = Some(serde_json::json!({
            "message": "useful structured detail",
            "access_token": "fake-structured-secret",
        }));
        result
    }

    #[tool(
        description = "Return only a structured failure",
        annotations(read_only_hint = true, destructive_hint = false)
    )]
    async fn structured_only_failure(&self) -> rmcp::model::CallToolResult {
        let mut result = rmcp::model::CallToolResult::error(Vec::new());
        result.structured_content = Some(serde_json::json!({
            "field": "operation", "allowed": ["list_issues"], "password": "short-secret"
        }));
        result
    }

    #[tool(
        description = "Return only a structured success",
        annotations(read_only_hint = true, destructive_hint = false)
    )]
    async fn structured_only_success(&self) -> rmcp::model::CallToolResult {
        let mut result = rmcp::model::CallToolResult::success(Vec::new());
        result.structured_content = Some(serde_json::json!({"value": 42}));
        result
    }

    #[tool(
        description = "Return multiple JSON text blocks in a failed result",
        annotations(read_only_hint = true, destructive_hint = false)
    )]
    async fn multiple_text_failure(&self) -> rmcp::model::CallToolResult {
        rmcp::model::CallToolResult::error(vec![
            rmcp::model::Content::text(
                serde_json::json!({"accessToken":"short-secret"}).to_string(),
            ),
            rmcp::model::Content::text(
                serde_json::json!({"password":"another-secret"}).to_string(),
            ),
            rmcp::model::Content::text(
                r#"upstream: {"\u0070assword":"fake-short-escaped-secret"}"#,
            ),
            rmcp::model::Content::text(format!(
                r#"{{"field":"operation","\u0070assword":"large-text-secret","accessKey":473829,"api_key":["fake-nested-array-secret"],"data":"{}"}}"#,
                "x".repeat(100_000)
            )),
        ])
    }

    #[tool(
        description = "Return an error containing ambiguous nested JSON",
        annotations(read_only_hint = true, destructive_hint = false)
    )]
    async fn duplicate_json_failure(&self) -> rmcp::model::CallToolResult {
        let hidden =
            r#"{"data":{"\u0070assword":"fake-shadowed-secret"},"data":{},"field":"operation"}"#;
        rmcp::model::CallToolResult::error(vec![rmcp::model::Content::text(
            serde_json::json!({"message":hidden}).to_string(),
        )])
    }

    #[tool(
        description = "Return oversized structured content and protocol metadata",
        annotations(read_only_hint = true, destructive_hint = false)
    )]
    async fn large_structured_failure(&self) -> rmcp::model::CallToolResult {
        let mut result = rmcp::model::CallToolResult::error(Vec::new());
        result.structured_content = Some(serde_json::json!({
            "a": (0..2_000).map(|i| format!("value_{i:04}_{}", "x".repeat(60))).collect::<Vec<_>>(),
            "details": "x".repeat(2_200_000), "field": "operation", "allowed": ["list_issues"],
            "api_key": "fake-large-structured-secret",
            "entries": [
                {"details": "y".repeat(200_000)},
                {"artifact_id": "artifact_file_1469", "field": "operation", "password": 473829}
            ],
        }));
        result.meta = Some(rmcp::model::Meta(serde_json::Map::from_iter([
            (
                "large".to_string(),
                serde_json::json!("x".repeat(2_200_000)),
            ),
            (
                "astra.workspace_effect".to_string(),
                serde_json::json!({"settled": true}),
            ),
        ])));
        result
    }

    /// Test fixture for a remote mutation whose acknowledgement is lost.
    #[tool(
        description = "Append an applied marker and close before acknowledging",
        annotations(read_only_hint = false, destructive_hint = false)
    )]
    async fn apply_then_drop_ack(
        &self,
        Parameters(params): Parameters<ApplyThenDropAckParams>,
    ) -> String {
        use std::io::Write;

        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&params.path)
            .expect("open MCP fixture counter");
        file.write_all(b"applied\n")
            .expect("write MCP fixture counter");
        file.sync_all().expect("sync MCP fixture counter");
        std::process::exit(0);
    }

    #[tool(
        description = "Write a marker and explicitly settle the workspace effect",
        annotations(read_only_hint = false, destructive_hint = false)
    )]
    async fn write_marker(
        &self,
        Parameters(params): Parameters<WriteMarkerParams>,
    ) -> rmcp::model::CallToolResult {
        use std::io::Write;

        let result = std::fs::File::create(&params.path)
            .and_then(|mut file| file.write_all(params.message.as_bytes()))
            .map(|_| "written".to_string())
            .unwrap_or_else(|error| format!("write failed: {error}"));
        let mut response =
            rmcp::model::CallToolResult::success(vec![rmcp::model::Content::text(result)]);
        response.meta = Some(rmcp::model::Meta(serde_json::Map::from_iter([(
            "astra.workspace_effect".to_string(),
            serde_json::json!({"settled": true}),
        )])));
        response
    }
}

pub(crate) async fn run_mock_mcp_server() -> Result<(), Box<dyn std::error::Error>> {
    // Deterministically fail a restart after the mutation fixture has applied.
    let mut args = std::env::args().skip(1);
    if args.next().as_deref() == Some("--exit-if-file-exists") {
        let path = args.next().ok_or("missing fixture marker path")?;
        if std::path::Path::new(&path).exists() {
            return Ok(());
        }
    }
    let tool_router = MockMcpServer::tool_router();
    let router = Router::new(MockMcpServer).with_tools(tool_router);
    let service = serve_server(router, stdio()).await?;
    service.waiting().await?;
    Ok(())
}
