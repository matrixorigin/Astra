#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;
use std::path::Path;

use astra_tools::executor::DefaultToolExecutor;
use astra_tools::shell_ops::BashPreflightRequest;
use serde_json::json;
use tokio_util::sync::CancellationToken;

fn executable(path: &Path, script: &str) {
    std::fs::write(path, format!("#!/bin/sh\n{script}\n")).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
}

fn preflight(request: BashPreflightRequest<'_>) -> Option<String> {
    if let BashPreflightRequest::Command { command, .. } = request {
        match std::env::var("ASTRA_RTK_CASE").unwrap().as_str() {
            "deny-original" if command == "cargo check" => return Some("original denied".into()),
            "deny-wrapper" if command.ends_with("/rtk cargo check") => {
                return Some("wrapper denied".into());
            }
            _ => {}
        }
    }
    None
}

async fn exercise(case: &str) {
    let root = std::env::current_dir().unwrap();
    let mut executor =
        DefaultToolExecutor::for_workspace(&root, "test", "local").with_bash_preflight(preflight);
    if case != "shared" {
        executor = executor.with_local_rtk();
    }
    let cancel = CancellationToken::new();
    if case == "cancel" {
        cancel.cancel();
    }
    let environment = if case == "scoped-env" {
        vec![("EXAMPLE".to_owned(), "test".to_owned())]
    } else {
        vec![]
    };
    let command = match case {
        "go-test" => "go test ./...",
        "git-status" => "git status",
        _ => "cargo check",
    };
    let result = executor
        .execute_bash_with_environment(&json!({"command":command}), &environment, &cancel, None)
        .await;
    let calls = std::fs::read_to_string(root.join("calls")).unwrap_or_default();
    let probed = root.join("probed").exists();
    match case {
        "filtered" => {
            assert!(!result.is_error, "{result:?}");
            assert_eq!(
                result.output.trim(),
                "filtered check",
                "version probe ran: {probed}"
            );
            assert_eq!(calls, "rtk cargo check\n");
        }
        "go-test" | "git-status" => {
            assert!(
                result.is_error && result.output.contains("raw failure"),
                "{result:?}"
            );
            assert_eq!(result.metadata.unwrap()["exit_code"], 17);
            assert_eq!(calls, format!("{command}\n"));
            assert!(!probed);
        }
        "failure" => {
            assert!(
                result.is_error && result.output.contains("broken fixture"),
                "{result:?}"
            );
            assert_eq!(result.metadata.unwrap()["exit_code"], 17);
            assert_eq!(calls, "rtk cargo check\n");
        }
        "deny-original" | "cancel" => {
            assert!(result.is_error && !probed && calls.is_empty(), "{result:?}");
        }
        _ => {
            assert!(!result.is_error, "{result:?}");
            assert_eq!(result.output.trim(), "raw check");
            assert_eq!(calls, "cargo check\n");
            if matches!(
                case,
                "shared" | "scoped-env" | "disabled" | "shadow" | "deny-wrapper" | "symlink"
            ) {
                assert!(!probed);
            }
        }
    }
}

// Re-exec with a per-case installation to isolate environment and discovery
// caches without mutating the test runner's process-wide PATH.
#[tokio::test]
async fn edge_bash_rtk() {
    if let Ok(case) = std::env::var("ASTRA_RTK_CASE") {
        return exercise(&case).await;
    }
    let tmp = tempfile::tempdir().unwrap();
    let home = tmp.path().canonicalize().unwrap();
    let bin = home.join(".local/bin");
    let tools = home.join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    std::fs::create_dir(&tools).unwrap();
    executable(
        &tools.join("cargo"),
        r#"echo "cargo $*" >> calls; echo "raw $*""#,
    );
    for name in ["go", "git"] {
        executable(
            &tools.join(name),
            r#"echo "${0##*/} $*" >> calls; echo "raw failure" >&2; exit 17"#,
        );
    }
    // Probes do not inherit the test's environment. Use a fixture file to
    // select each response, and a fresh process and workspace per scenario.
    let script = r#"
if [ "$1" = --fixture-ready ]; then echo ready; exit 0; fi
home="${0%/.local/bin/rtk}"
read -r mode < "$home/mode" || exit 9
case "$1" in
--version)
    : > "$home/$mode/probed"
    if [ "$mode" = wrong-version ]; then echo "other 1.3.0"; else echo "rtk 1.3.0"; fi ;;
rewrite)
    case "$mode" in
    failure) echo "rtk $3"; exit 0 ;;
    unrelated) echo "other tool" ;;
    declined) echo "rtk cargo check"; exit 1 ;;
    malformed) echo "rtk cargo check && echo surprise" ;;
    timeout) exec /bin/sleep 30 ;;
    *) echo "rtk $3"; exit 3 ;;
    esac ;;
*)
    [ "$RTK_TEE/$RTK_RECALL/$RTK_TELEMETRY_DISABLED" = 0/0/1 ] || exit 90
    echo "rtk $*" >> calls
    if [ "$mode" = failure ]; then echo "broken fixture" >&2; exit 17; fi
    echo "filtered check" ;;
esac"#;
    executable(&bin.join("rtk"), script);
    // Complete first-execution OS checks before the bounded version probe.
    let ready = std::process::Command::new(bin.join("rtk"))
        .arg("--fixture-ready")
        .output()
        .unwrap();
    assert_eq!(ready.stdout, b"ready\n");
    for case in [
        "filtered",
        "git-status",
        "go-test",
        "failure",
        "missing",
        "disabled",
        "shared",
        "scoped-env",
        "shadow",
        "symlink",
        "wrong-version",
        "unrelated",
        "declined",
        "malformed",
        "timeout",
        "deny-original",
        "deny-wrapper",
        "cancel",
    ] {
        let root = home.join(case);
        std::fs::create_dir(&root).unwrap();
        std::fs::write(home.join("mode"), format!("{case}\n")).unwrap();
        let mut path = vec![tools.clone()];
        if matches!(case, "shadow" | "symlink") {
            executable(&root.join("rtk"), r#": > "${0%/rtk}/probed"; exit 1"#);
            if case == "symlink" {
                let cargo = home.join(".cargo/bin");
                std::fs::create_dir_all(&cargo).unwrap();
                std::os::unix::fs::symlink(root.join("rtk"), cargo.join("rtk")).unwrap();
                path.push(cargo);
            } else {
                path.push(root.clone());
            }
        }
        if case != "missing" {
            path.push(bin.clone());
        }
        path.extend(["/usr/bin".into(), "/bin".into()]);
        let path = std::env::join_paths(path).unwrap();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "edge_bash_rtk", "--nocapture"])
            .current_dir(root)
            .env("PATH", path)
            .env("HOME", &home)
            .env("RTK_DISABLED", if case == "disabled" { "1" } else { "0" })
            .env("ASTRA_RTK_CASE", case)
            .output()
            .unwrap();
        assert!(
            output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
            "{case}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}
