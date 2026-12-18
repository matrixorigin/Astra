//! Tool search: delegates to astra_tools::tool_search.
//!
//! Union of the bound local CLI catalog +
//! provider-owned dynamic schemas.
//! This keeps `tool_search(names=["..."])` aligned with the tool surface the local
//! CLI actually exposes, while still allowing deferred activation of
//! MCP and CLI-provider tools.

use astra_turn_core::tool::schema::retain_tool_schemas_by_names;
use serde_json::Value;

use super::ToolExecutor;

impl ToolExecutor {
    pub(super) fn tool_search(&self, args: &Value) -> astra_tools::ToolResult {
        let Some(allowed_names) = self.current_searchable_tool_names() else {
            return astra_tools::tool_search::tool_search_result(&[], args);
        };
        let mut pool = self.bound_local_tool_schemas();
        pool.extend(self.provider_owned_schemas_snapshot("provider_owned_schemas_tool_search"));
        retain_tool_schemas_by_names(&mut pool, &allowed_names);
        astra_tools::tool_search::tool_search_result(&pool, args)
    }
}
