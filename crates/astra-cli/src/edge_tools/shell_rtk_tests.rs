// Use a fresh process so host detection sees this test's PATH and HOME only.
#[cfg(unix)]
#[tokio::test]
async fn bash_uses_local_rtk_only_for_plain_foreground_commands() {
    use std::os::unix::fs::PermissionsExt;
    if let Some(root) = std::env::var_os("ASTRA_TEST_RTK_ROOT") {
        let dir = std::path::PathBuf::from(root);
        let executor = test_executor_in(&dir);
        let run = |command: &'static str| {
            let executor = &executor;
            async move {
                executor
                    .execute_with_metadata("bash", &serde_json::json!({"command": command}))
                    .await
                    .output
            }
        };
        for command in ["cargo check", "cargo test"] {
            let output = run(command).await;
            assert!(output.contains(&format!("filtered {command}")), "{output}");
        }
        for (command, expected) in [
            ("git status", "raw status"),
            ("go test ./...", "raw test ./..."),
            ("git diff", "raw diff"),
            ("cargo test --lib", "raw test --lib"),
            ("cargo check | cat", "raw check"),
        ] {
            let output = run(command).await;
            assert!(output.contains(expected), "{command}: {output}");
        }
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let home = tmp.path().canonicalize().unwrap();
    let bin = home.join(".local/bin");
    let root = home.join("project");
    std::fs::create_dir_all(&bin).unwrap();
    std::fs::create_dir(&root).unwrap();
    for (name, script) in [
        ("cargo", "echo raw \"$@\""),
        ("go", "echo raw \"$@\""),
        ("git", "echo raw \"$@\""),
        (
            "rtk",
            r#"case "$1" in
--version) echo "rtk 1.3.0" ;;
rewrite) echo "rtk $3"; exit 3 ;;
*) echo filtered "$@" ;;
esac"#,
        ),
    ] {
        let path = bin.join(name);
        std::fs::write(&path, format!("#!/bin/sh\n{script}\n")).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    // macOS can spend seconds inspecting a newly written executable.
    // Finish installing the fixture before testing the bounded probes.
    let version = std::process::Command::new(bin.join("rtk"))
        .arg("--version")
        .output()
        .unwrap();
    assert_eq!(version.stdout, b"rtk 1.3.0\n");
    let result = std::process::Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg(std::thread::current().name().unwrap())
        .arg("--nocapture")
        .env("ASTRA_TEST_RTK_ROOT", &root)
        .env("HOME", &home)
        .env("PATH", format!("{}:/usr/bin:/bin", bin.display()))
        .env_remove("RTK_DISABLED")
        .current_dir(&root)
        .output()
        .unwrap();
    assert!(
        result.status.success() && String::from_utf8_lossy(&result.stdout).contains("1 passed"),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
}
