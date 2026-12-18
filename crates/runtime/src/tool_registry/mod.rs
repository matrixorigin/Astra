//! Tool surface registry: deterministic always_load tools plus explicit deferred activation.
//!
//! Layered architecture:
//!
//! 1. **AlwaysLoad tools** — stable schemas included in `tools[]` for tool-bearing turns.
//! 2. **Deferred tools** — advertised compactly and activated with `tool_search`.
//! 3. **Declaration drift checks** — test metadata keeps schema, runtime, and
//!    provider inventories from drifting silently.
//!
//! The registry never promotes a deferred tool by query text alone. This keeps
//! the tool surface cache-stable and makes activation intent explicit.

use astra_turn_core::tool_registry_meta::TOOL_CATALOG;

mod registry;
pub mod surface;

#[cfg(test)]
mod surface_tests;

pub use registry::ToolRegistry;

pub const DEFAULT_TOOL_SCHEMA_BUDGET_TOKENS: u32 = 800;

// ─── Tests ──────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use astra_config::user_profile::{TurnCommunicativeAct, TurnIntent, TurnIntentDomain};
    use astra_turn_core::tool::schema::tool_schema_name;
    use astra_turn_core::tool_registry_report::ToolSelectionReport;
    use serde_json::Value;
    use serde_json::json;

    fn mock_schemas() -> Vec<Value> {
        // Build schemas matching TOOL_CATALOG names
        TOOL_CATALOG
            .iter()
            .map(|t| {
                json!({
                    "type": "function",
                    "function": {
                        "name": t.name,
                        "description": t.description,
                        "parameters": {"type": "object", "properties": {}}
                    }
                })
            })
            .collect()
    }

    // ── Catalog invariants ──

    #[test]
    fn catalog_has_unique_non_empty_names() {
        assert!(!TOOL_CATALOG.is_empty(), "tool catalog must not be empty");
        let mut seen = std::collections::BTreeSet::new();
        for tool in TOOL_CATALOG {
            assert!(!tool.name.is_empty(), "catalog tool name must not be empty");
            assert!(
                seen.insert(tool.name),
                "duplicate catalog tool name: {}",
                tool.name
            );
        }
    }

    #[test]
    fn always_load_tools_are_core_set() {
        let always_load: std::collections::HashSet<&str> = surface::default_always_load_names()
            .iter()
            .map(String::as_str)
            .collect();
        // Runtime default catalog core — file, edit, search, artifact recovery,
        // explicit deferred activation, and immediate execution observation.
        assert!(always_load.contains(&"bash"));
        assert!(always_load.contains(&"read_file"));
        assert!(always_load.contains(&"str_replace"));
        assert!(always_load.contains(&"list_dir"));
        assert!(!always_load.contains(&"memory"));
        assert!(
            always_load.contains(&"write_file"),
            "write_file completes the read/edit/write triad"
        );
        assert!(always_load.contains(&"grep"));
        assert!(
            !always_load.contains(&"glob"),
            "glob is a specialized navigation capability and must stay deferred"
        );
        assert!(
            !always_load.contains(&"git"),
            "the consolidated Git action union must remain deferred; shell covers ordinary inspection and explicit selection keeps its large schema out of the stable prefix"
        );
        assert!(
            always_load.contains(&"introspect") && !always_load.contains(&"reflect"),
            "immediate execution recovery is eager; history reflection is deferred"
        );
        assert!(
            !always_load.contains(&"web_fetch") && !always_load.contains(&"session"),
            "runtime-deferred tools must not stay catalog-always_load"
        );
    }

    #[test]
    fn all_tool_names_match_catalog() {
        let names = ToolRegistry::all_tool_names();
        assert_eq!(names.len(), TOOL_CATALOG.len());
        for tool in TOOL_CATALOG {
            assert!(names.contains(&tool.name), "missing: {}", tool.name);
        }
    }

    // ── Tool surface contract ──

    #[test]
    fn utility_operations_remain_available_without_taxing_every_request() {
        let surface = surface::ToolSurface::build(
            astra_tools::schemas::all_tool_schemas(),
            &astra_config::ToolSurfaceConfig::default(),
            &[],
        );
        for name in ["memory", "reflect", "notify"] {
            assert!(surface.deferred().iter().any(|entry| entry.name == name));
            let selected: Value = serde_json::from_str(&astra_tools::tool_search::tool_search(
                &astra_tools::schemas::all_tool_schemas(),
                &json!({"names":[name]}),
            ))
            .unwrap();
            assert_eq!(selected["matches"][0]["name"], name);
        }
    }

    #[test]
    fn typed_code_task_leaves_lsp_deferred() {
        let registry = ToolRegistry::new(mock_schemas());
        let intent = TurnIntent::default()
            .with_communicative_act(TurnCommunicativeAct::Task)
            .with_domain(TurnIntentDomain::Code);
        let selected = registry.build_turn_surface(Some(&intent));
        let names = ToolRegistry::visible_names(&selected);
        assert!(
            !names.contains(&"lsp".to_string()),
            "lsp is deferred until explicit activation, got: {:?}",
            names
        );
    }

    #[test]
    fn typed_task_zero_budget_includes_always_load() {
        let registry = ToolRegistry::new(mock_schemas());
        let intent = TurnIntent::default().with_communicative_act(TurnCommunicativeAct::Task);
        let (result, _report) = registry.build_turn_surface_with_report(Some(&intent), 0);
        let names = ToolRegistry::visible_names(&result);
        assert!(
            names.contains(&"bash".to_string()),
            "typed task with zero budget must still include always_load bash"
        );
        assert!(
            names.contains(&"read_file".to_string()),
            "typed task with zero budget must still include always_load read_file"
        );
        assert_eq!(names.len(), registry.always_load_tool_names_sorted().len());
    }

    #[test]
    fn budget_does_not_add_deferred_tools() {
        let registry = ToolRegistry::new(mock_schemas());
        let (result, _report) = registry.build_turn_surface_with_report(None, 50);
        let names = ToolRegistry::visible_names(&result);
        assert_eq!(names, registry.always_load_tool_names_sorted());
    }

    #[test]
    fn tool_capable_acts_and_domains_share_one_stable_surface() {
        let registry = ToolRegistry::new(mock_schemas());
        let baseline = registry.build_turn_surface(None);
        let baseline_bytes =
            serde_json::to_vec(&baseline).expect("baseline surface must serialize");

        for act in [
            TurnCommunicativeAct::Task,
            TurnCommunicativeAct::Question,
            TurnCommunicativeAct::Unknown,
        ] {
            for domain in [
                TurnIntentDomain::GitHub,
                TurnIntentDomain::Git,
                TurnIntentDomain::Code,
                TurnIntentDomain::Memory,
                TurnIntentDomain::Web,
                TurnIntentDomain::System,
                TurnIntentDomain::Database,
            ] {
                let intent = TurnIntent::default()
                    .with_communicative_act(act)
                    .with_domain(domain);
                let selected = registry.build_turn_surface(Some(&intent));
                let selected_bytes =
                    serde_json::to_vec(&selected).expect("selected surface must serialize");
                assert_eq!(
                    selected_bytes, baseline_bytes,
                    "{act:?}/{domain:?} must not promote domain-specific deferred tools"
                );
            }
        }
    }

    // ── ToolRegistry integration ──

    #[test]
    fn typed_github_domain_leaves_github_tool_deferred() {
        let registry = ToolRegistry::new(mock_schemas());
        let intent = TurnIntent::default()
            .with_communicative_act(TurnCommunicativeAct::Question)
            .with_domain(TurnIntentDomain::GitHub);
        let selected = registry.build_turn_surface(Some(&intent));
        let names = ToolRegistry::visible_names(&selected);
        assert!(
            !names.contains(&"github".to_string()),
            "github must stay deferred until activated, got: {:?}",
            names
        );
        // AlwaysLoad always present
        assert!(names.contains(&"bash".to_string()));
        assert!(names.contains(&"read_file".to_string()));
    }

    #[test]
    fn runtime_surface_keeps_default_deferred_tool_deferred_when_relevant() {
        let registry = ToolRegistry::new_with_tool_surface(
            mock_schemas(),
            &astra_config::ToolSurfaceConfig::default(),
        );
        let intent = TurnIntent::default()
            .with_communicative_act(TurnCommunicativeAct::Question)
            .with_domain(TurnIntentDomain::Web);
        let (selected, _report) = registry.build_turn_surface_with_report(Some(&intent), 800);
        let names = ToolRegistry::visible_names(&selected);

        assert!(
            !registry
                .always_load_schemas()
                .iter()
                .any(|(name, _)| name == "web_fetch"),
            "web_fetch is intentionally deferred by the runtime surface"
        );
        assert!(
            !names.contains(&"web_fetch".to_string()),
            "runtime tool surface must not add deferred catalog tools from a typed domain alone; got: {names:?}"
        );
    }

    #[test]
    fn explicit_non_work_acts_use_no_tools_across_domains() {
        let registry = ToolRegistry::new(mock_schemas());
        for act in [
            TurnCommunicativeAct::Acknowledgement,
            TurnCommunicativeAct::Social,
        ] {
            for domain in [
                None,
                Some(TurnIntentDomain::GitHub),
                Some(TurnIntentDomain::Code),
                Some(TurnIntentDomain::Database),
            ] {
                let mut intent = TurnIntent::default().with_communicative_act(act);
                intent.domain = domain;
                let selected = registry.build_turn_surface(Some(&intent));
                assert!(
                    selected.is_empty(),
                    "{act:?}/{domain:?} must not spend schema tokens"
                );
            }
        }
    }

    // ── Schema-budget report assembly ──

    #[test]
    fn report_schema_budget_total_does_not_change_visible_tools() {
        let schemas = mock_schemas();
        let registry = ToolRegistry::new(schemas);
        let (small, small_report) = registry.build_turn_surface_with_report(None, 500);
        let (large, large_report) = registry.build_turn_surface_with_report(None, 6000);
        assert_eq!(
            ToolRegistry::visible_names(&large),
            ToolRegistry::visible_names(&small)
        );
        assert_eq!(small_report.schema_budget_total, 500);
        assert_eq!(large_report.schema_budget_total, 6000);
    }

    #[test]
    fn report_budget_zero_still_returns_always_load() {
        let schemas = mock_schemas();
        let registry = ToolRegistry::new(schemas);
        let (selected, report) = registry.build_turn_surface_with_report(None, 0);
        // AlwaysLoad tools are budget-exempt, always included
        assert_eq!(
            selected.len(),
            registry.always_load_tool_names_sorted().len()
        );
        assert_eq!(report.schema_budget_total, 0);
    }

    // ── Real token measurement ──

    #[test]
    fn measured_costs_populated_for_all_tools() {
        let registry = ToolRegistry::new(mock_schemas());
        for tool in TOOL_CATALOG {
            let cost = registry.token_cost(tool.name);
            assert!(
                cost > 0,
                "tool {} should have positive token cost, got {}",
                tool.name,
                cost
            );
        }
    }

    #[test]
    fn measured_cost_uses_real_schema_size() {
        let schemas = mock_schemas();
        let registry = ToolRegistry::new(schemas.clone());
        // The real cost should be based on the serialized schema sent to the
        // provider, not the static catalog estimate or an unprojected copy.
        let bash_cost = registry.token_cost("bash");
        let projected = registry.always_load_only();
        let bash = projected
            .iter()
            .find(|schema| tool_schema_name(schema) == Some("bash"))
            .expect("bash should be resident in the mock surface");
        let bash_json = serde_json::to_string(bash).unwrap();
        let expected = astra_turn_core::section_types::estimate_text_tokens(&bash_json);
        assert_eq!(
            bash_cost, expected,
            "measured cost should use the shared text token estimator"
        );
    }

    #[test]
    fn measured_cost_uses_shared_estimator_for_unicode_schema() {
        let schema = json!({
            "type": "function",
            "function": {
                "name": "unicode_tool",
                "description": "你好世界🚀🔥💻",
                "parameters": {"type": "object", "properties": {}}
            }
        });
        let registry = ToolRegistry::new(vec![schema.clone()]);
        let schema_json = serde_json::to_string(&schema).unwrap();

        assert_eq!(
            registry.token_cost("unicode_tool"),
            astra_turn_core::section_types::estimate_text_tokens(&schema_json)
        );
    }

    #[test]
    fn resident_surface_cost_matches_projected_wire_schemas() {
        let registry = ToolRegistry::new(astra_tools::schemas::all_tool_schemas());
        let projected_cost: u32 = registry
            .always_load_only()
            .iter()
            .map(|schema| {
                astra_turn_core::section_types::estimate_text_tokens(
                    &serde_json::to_string(schema).expect("schema serialization"),
                )
            })
            .sum();

        assert_eq!(
            registry.total_always_load_token_cost(),
            projected_cost,
            "resident token accounting must describe the exact provider wire surface"
        );
    }

    #[test]
    fn token_cost_falls_back_to_catalog_for_unknown() {
        let registry = ToolRegistry::new(vec![]); // No schemas
        let cost = registry.token_cost("nonexistent_tool");
        assert_eq!(cost, 40, "unknown tool should fall back to default 40");
    }

    // ── Surface report ──

    #[test]
    fn build_surface_with_report_returns_consistent_data() {
        let registry = ToolRegistry::new(mock_schemas());
        let (schemas, report) = registry.build_turn_surface_with_report(None, 3000);
        assert_eq!(schemas.len(), report.visible_count as usize);
        assert_eq!(ToolRegistry::visible_names(&schemas), report.visible_tools);
        assert_eq!(report.schema_budget_total, 3000);
    }

    #[test]
    fn build_surface_with_report_non_work_act_is_empty() {
        let registry = ToolRegistry::new(mock_schemas());
        let intent = TurnIntent::default().with_communicative_act(TurnCommunicativeAct::Social);
        let (schemas, report) = registry.build_turn_surface_with_report(Some(&intent), 3000);
        assert_eq!(
            report.schema_budget_used, 0,
            "non-work act should use 0 budget"
        );
        assert!(schemas.is_empty());
        assert_eq!(report.visible_count, 0);
    }

    // ── Surface feedback ──

    #[test]
    fn feedback_perfect_precision() {
        let report = ToolSelectionReport {
            visible_tools: vec!["bash".into(), "github".into()],
            visible_count: 2,
            schema_budget_used: 50,
            schema_budget_total: 3000,
        };
        let fb = report.feedback(&["github".into()]);
        // precision = hits(1) / visible(2) = 0.5
        assert!(
            (fb.precision - 0.5).abs() < 0.01,
            "precision: 1 of 2 visible tools was used"
        );
        // recall = hits(1) / used(1) = 1.0
        assert_eq!(fb.recall, 1.0, "all used tools were visible");
        assert_eq!(fb.unused_count, 1, "bash was visible but not used");
    }

    #[test]
    fn feedback_no_tools_used() {
        let report = ToolSelectionReport {
            visible_tools: vec!["bash".into(), "github".into()],
            visible_count: 2,
            schema_budget_used: 50,
            schema_budget_total: 3000,
        };
        let fb = report.feedback(&[]);
        // precision = 0/2 = 0.0 (nothing used)
        assert!(
            (fb.precision).abs() < 0.01,
            "no tools used → zero precision"
        );
        // recall = vacuously 1.0 (nothing to miss)
        assert_eq!(fb.recall, 1.0, "empty usage = vacuously perfect recall");
        assert_eq!(fb.unused_count, 2);
    }

    #[test]
    fn feedback_tool_not_visible() {
        let report = ToolSelectionReport {
            visible_tools: vec!["bash".into()],
            visible_count: 1,
            schema_budget_used: 30,
            schema_budget_total: 3000,
        };
        let fb = report.feedback(&["github".into()]);
        // precision = 0/1 = 0.0 (visible bash, never used)
        assert_eq!(fb.precision, 0.0, "visible tool wasn't used -> precision 0");
        // recall = 0/1 = 0.0 (used tool wasn't visible)
        assert_eq!(fb.recall, 0.0, "used tool wasn't visible -> recall 0");
        assert_eq!(fb.unused_count, 1, "bash visible but not used");
    }

    // ── Phase 6: Testing gap coverage ──

    #[test]
    fn tiny_schema_budget_does_not_hide_always_load_tools() {
        // Phase 6.2: schema-budget exhaustion boundary
        let reg = ToolRegistry::new(mock_schemas());
        // Use a very small schema budget — always_load tools remain budget-exempt.
        let (schemas, report) = reg.build_turn_surface_with_report(None, 1);
        assert!(
            schemas.len() >= reg.always_load_tool_names_sorted().len(),
            "should always include always_load tools even with tiny budget"
        );
        assert!(report.schema_budget_used <= 1 || report.schema_budget_used == 0);
    }

    #[test]
    fn acknowledgement_returns_no_tools() {
        let reg = ToolRegistry::new(mock_schemas());
        let intent =
            TurnIntent::default().with_communicative_act(TurnCommunicativeAct::Acknowledgement);
        let (schemas, _) = reg.build_turn_surface_with_report(Some(&intent), 2000);
        assert!(
            schemas.is_empty(),
            "typed acknowledgement should be tool-free"
        );
    }

    #[test]
    fn surface_report_schemas_and_names_consistent() {
        // Phase 6: Data consistency check
        let reg = ToolRegistry::new(mock_schemas());
        let (schemas, report) = reg.build_turn_surface_with_report(None, 800);
        assert_eq!(
            schemas.len(),
            report.visible_count as usize,
            "schema count should match report count"
        );
        assert_eq!(
            schemas.len(),
            report.visible_tools.len(),
            "schema count should match selected names count"
        );
    }

    #[test]
    fn surface_report_schema_budget_used_excludes_deferred_discovery_entries() {
        let registry = ToolRegistry::new(mock_schemas());
        let (_schemas, report) = registry.build_turn_surface_with_report(None, 800);
        assert_eq!(report.schema_budget_used, 0);
    }
}
