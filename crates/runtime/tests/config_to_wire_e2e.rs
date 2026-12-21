//! P0-T end-to-end: user's `runtime.toml` `[tool_surface].pinned_tools`
//! flows all the way through `RuntimeConfig::load` → `ToolSurface::build`
//! → always_load schemas that would be sent on the wire as `tools[]`.
//!
//! Without this test, a typo in any hop (config → surface → wire) fails
//! silently. The whole "user can customize their tools[]" promise rests
//! on this path being intact.

use astra_config::runtime_config::RuntimeConfig;
use astra_runtime::tool_registry::surface::ToolSurface;
use serde_json::Value;
use std::io::Write;

fn catalog_schemas() -> Vec<Value> {
    astra_tools::schemas::all_tool_schemas()
}

fn names(schemas: &[Value]) -> Vec<String> {
    schemas
        .iter()
        .filter_map(|s| {
            s.get("function")
                .and_then(|f| f.get("name"))
                .and_then(Value::as_str)
                .map(String::from)
        })
        .collect()
}

/// Run a test block with a temporary `~/.astra/config/runtime.toml`.
/// Restores the original HOME on drop.
fn with_user_runtime_toml<F: FnOnce(&RuntimeConfig)>(contents: &str, f: F) {
    let tmp = tempfile::tempdir().expect("tempdir");
    let astra_dir = tmp.path().join(".astra").join("config");
    std::fs::create_dir_all(&astra_dir).unwrap();
    let toml_path = astra_dir.join("runtime.toml");
    let mut file = std::fs::File::create(&toml_path).unwrap();
    file.write_all(contents.as_bytes()).unwrap();
    drop(file);

    // Scoped HOME override. RuntimeConfig::load reads dirs::home_dir() →
    // $HOME on Linux. Previous value restored after test.
    // Tests in this file run serially via `serial_test` to avoid races.
    let old_home = std::env::var("HOME").ok();
    // SAFETY: serial_test gates ensure no concurrent test reads HOME.
    unsafe {
        std::env::set_var("HOME", tmp.path());
    }

    let config = RuntimeConfig::load();
    f(&config);

    unsafe {
        if let Some(h) = old_home {
            std::env::set_var("HOME", h);
        } else {
            std::env::remove_var("HOME");
        }
    }
}

#[test]
#[serial_test::serial]
fn user_pinned_tools_can_defer_a_default_in_wire() {
    with_user_runtime_toml(
        r#"
[tool_surface]
pinned_tools = ["-grep"]
"#,
        |config| {
            let surface = ToolSurface::build(catalog_schemas(), &config.tool_surface, &[]);
            let always_load = names(&surface.always_load_schemas());
            assert!(
                !always_load.iter().any(|n| n == "grep"),
                "`-grep` must remove grep from the resident wire surface: {always_load:?}"
            );
            let deferred: Vec<&str> = surface.deferred().iter().map(|e| e.name.as_str()).collect();
            assert!(
                deferred.contains(&"grep"),
                "a deferred default remains discoverable in the manifest"
            );
            assert!(
                always_load.iter().any(|n| n == "tool_search"),
                "the activation protocol floor must remain resident"
            );
        },
    );
}

#[test]
#[serial_test::serial]
fn user_pinned_tools_adds_web_fetch_to_wire() {
    with_user_runtime_toml(
        r#"
[tool_surface]
pinned_tools = ["web_fetch"]
"#,
        |config| {
            let surface = ToolSurface::build(catalog_schemas(), &config.tool_surface, &[]);
            let always_load = names(&surface.always_load_schemas());
            assert!(
                always_load.iter().any(|n| n == "web_fetch"),
                "web_fetch must be always_load per user config: got {always_load:?}"
            );
            // Default always-load tools still there.
            assert!(always_load.iter().any(|n| n == "bash"));
            for name in ["reflect", "notify"] {
                assert!(!always_load.iter().any(|n| n == name));
                assert!(
                    surface.deferred().iter().any(|entry| entry.name == name),
                    "{name} must remain discoverable when another tool is pinned"
                );
            }
        },
    );
}

#[test]
#[serial_test::serial]
fn missing_toml_defaults_are_in_wire() {
    // Empty TOML dir — no overrides. Wire reflects the default always_load identities exactly.
    with_user_runtime_toml("# empty", |config| {
        let surface = ToolSurface::build(catalog_schemas(), &config.tool_surface, &[]);
        let always_load = names(&surface.always_load_schemas());
        // The wire default is derived from the single ToolSpec load-policy
        // authority; do not duplicate a second hand-maintained list here.
        for must in astra_runtime::tool_registry::surface::default_always_load_names() {
            assert!(
                always_load.iter().any(|n| n == must),
                "missing default {must}"
            );
        }
        for name in ["reflect", "notify"] {
            assert!(!always_load.iter().any(|n| n == name));
            assert!(surface.deferred().iter().any(|entry| entry.name == name));
        }
        // Workflow-sized tools are intentionally deferred by default.
        assert!(!always_load.iter().any(|n| n == "web_fetch"));
    });
}

#[test]
#[serial_test::serial]
fn user_pinned_tools_can_restore_deferred_workflows_to_wire() {
    with_user_runtime_toml(
        r#"
[tool_surface]
pinned_tools = ["-memory", "reflect", "notify"]
"#,
        |config| {
            let surface = ToolSurface::build(catalog_schemas(), &config.tool_surface, &[]);
            let always_load = names(&surface.always_load_schemas());
            assert!(!always_load.iter().any(|name| name == "memory"));
            assert!(
                surface
                    .deferred()
                    .iter()
                    .any(|entry| entry.name == "memory")
            );
            for name in ["reflect", "notify"] {
                assert_eq!(always_load.iter().filter(|n| *n == name).count(), 1);
                assert!(!surface.deferred().iter().any(|entry| entry.name == name));
            }
            assert!(always_load.iter().any(|n| n == "tool_search"));
            assert!(always_load.iter().any(|n| n == "introspect"));
        },
    );
}

#[test]
#[serial_test::serial]
fn malformed_toml_falls_back_to_defaults_silently() {
    // Malformed TOML: the load() path silently uses defaults. Document
    // this behavior with an explicit test so it doesn't regress into
    // either (a) panic mid-turn or (b) random hot-reload behavior.
    with_user_runtime_toml(
        r#"
[tool_surface
pinned_tools = ["web_fetch
"#,
        |config| {
            let surface = ToolSurface::build(catalog_schemas(), &config.tool_surface, &[]);
            let always_load = names(&surface.always_load_schemas());
            assert!(
                !always_load.iter().any(|n| n == "web_fetch"),
                "malformed TOML must NOT silently always-load web_fetch; fallback to defaults"
            );
            assert!(always_load.iter().any(|n| n == "bash"));
        },
    );
}

#[test]
#[serial_test::serial]
fn user_pinned_tools_cannot_restore_removed_repository_tools() {
    with_user_runtime_toml(
        r#"
[tool_surface]
pinned_tools = ["git", "github"]
"#,
        |config| {
            assert_eq!(config.tool_surface.pinned_tools, ["git", "github"]);
            let surface = ToolSurface::build(catalog_schemas(), &config.tool_surface, &[]);
            let always_load = names(&surface.always_load_schemas());
            for removed in ["git", "github"] {
                assert!(!always_load.iter().any(|name| name == removed));
                assert!(!surface.deferred().iter().any(|entry| entry.name == removed));
            }
            assert!(always_load.iter().any(|name| name == "bash"));
        },
    );
}
