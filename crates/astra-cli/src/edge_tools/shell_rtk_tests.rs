// Use a fresh process so host detection sees this test's PATH and HOME only.
#[cfg(unix)]
#[tokio::test]
async fn bash_uses_local_rtk_only_for_plain_foreground_commands() {
    use std::os::unix::fs::PermissionsExt;
    if let Some(root) = std::env::var_os("ASTRA_TEST_RTK_ROOT") {
        let dir = std::path::PathBuf::from(root);
        let tasks = crate::edge_tools::background_tasks::BackgroundTaskRegistry::new(
            dir.parent().unwrap().join("captures"),
        );
        let executor = test_executor_in(&dir).with_background_tasks(tasks);
        // Drive a real handoff. The wrapper withholds individual failures,
        // whereas Cargo publishes them before the suite finishes.
        std::fs::write(dir.join("hold-suite"), "").unwrap();
        let handoff = executor
            .execute_with_metadata(
                "bash",
                &serde_json::json!({"command":"cargo test","yield_time_ms":1}),
            )
            .await;
        let id = handoff.tool_result_fields.as_ref().unwrap()["background_task_id"]
            .as_str()
            .expect("running suite");
        let mut activity = executor.background_tasks.output_activity(id).unwrap();
        tokio::time::timeout(
            Duration::from_secs(5),
            activity.wait_for(|revision| *revision > 0),
        )
        .await
        .expect("suite published progress")
        .unwrap();
        let task = serde_json::json!({"task_id":id});
        let live = executor.execute_with_metadata("task_output", &task).await;
        let stopped = executor.execute_with_metadata("task_stop", &task).await;
        assert!(!stopped.is_error, "{stopped:?}");
        let terminal = tokio::time::timeout(
            Duration::from_secs(10),
            executor.background_tasks.subscription(id).unwrap().wait(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            terminal.tool_result_fields.as_ref().unwrap()["error_kind"],
            "cancelled"
        );
        let final_output = executor.execute_with_metadata("task_output", &task).await;
        for output in [live, final_output] {
            assert!(
                output.output.contains("test first ... FAILED"),
                "{output:?}"
            );
        }
        assert_eq!(
            std::fs::read_to_string(dir.join("launches")).unwrap(),
            "cargo\n"
        );
        std::fs::remove_file(dir.join("hold-suite")).unwrap();

        // The filtered stream omits the build script diagnostic even on
        // natural exit. A timed command must keep the original stderr.
        std::fs::write(dir.join("build-error"), "").unwrap();
        let failed = executor.execute_with_metadata("bash",
            &serde_json::json!({"command":"cargo check","yield_time_ms":30_000})).await;
        assert!(failed.is_error && failed.output.contains("native dependency DEMO_LIB not found"), "{failed:?}");
        assert_eq!(failed.tool_result_fields.unwrap()["exit_code"], 101);
        std::fs::remove_file(dir.join("build-error")).unwrap();

        for args in [
            serde_json::json!({"command":"cargo check"}),
            serde_json::json!({"command":"cargo test"}),
        ] {
            let command = args["command"].as_str().unwrap();
            let result = executor.execute_with_metadata("bash", &args).await;
            assert!(
                !result.is_error && result.output.contains(&format!("filtered {command}")),
                "{result:?}"
            );
            let fields = result.tool_result_fields.unwrap();
            assert_eq!(fields["rtk_attempted"], true);
            assert_eq!(fields["exit_code"], 0);
        }
        let foreground_only = test_executor_in(&dir);
        let result = foreground_only
            .execute_with_metadata("bash", &serde_json::json!({"command":"cargo test"}))
            .await;
        assert!(result.output.contains("filtered cargo test"), "{result:?}");
        assert_eq!(result.tool_result_fields.unwrap()["rtk_attempted"], true);

        // A short wait can either finish inline or hand off to the task owner.
        // A failed wrapper must never fall back to running Cargo again.
        std::fs::write(dir.join("fail-rtk"), "").unwrap();
        for (args, expected, code) in [
            (
                serde_json::json!({"command":"cargo test","yield_time_ms":30_000}),
                "raw test",
                0,
            ),
            (
                serde_json::json!({"command":"cargo check","yield_time_ms":1}),
                "raw check",
                0,
            ),
            (
                serde_json::json!({"command":"cargo check"}),
                "filtered failure",
                17,
            ),
            (
                serde_json::json!({"command":"cargo test","yield_time_ms":0}),
                "raw test",
                0,
            ),
            (
                serde_json::json!({"command":"cargo test","yield_time_ms":30_000,"stdin":true}),
                "raw test",
                0,
            ),
        ] {
            let result = executor.execute_with_metadata("bash", &args).await;
            let terminal = if let Some(id) = result
                .tool_result_fields
                .as_ref()
                .and_then(|fields| fields.get("background_task_id"))
                .and_then(serde_json::Value::as_str)
            {
                tokio::time::timeout(
                    Duration::from_secs(10),
                    executor.background_tasks.subscription(id).unwrap().wait(),
                )
                .await
                .unwrap()
                .unwrap()
            } else {
                std::sync::Arc::new(result)
            };
            assert!(terminal.output.contains(expected), "{terminal:?}");
            let fields = terminal.tool_result_fields.as_ref().unwrap();
            assert_eq!(fields["exit_code"], code);
            assert_eq!(
                fields.get("rtk_attempted"),
                (code == 17).then_some(&serde_json::Value::Bool(true))
            );
        }
        std::fs::remove_file(dir.join("fail-rtk")).unwrap();
        for (command, expected) in [
            ("git status", "raw status"),
            ("go test ./...", "raw test ./..."),
            ("git diff", "raw diff"),
            ("cargo test --lib", "raw test --lib"),
            ("cargo check | cat", "raw check"),
        ] {
            let result = executor
                .execute_with_metadata("bash", &serde_json::json!({"command":command}))
                .await;
            assert!(result.output.contains(expected), "{command}: {result:?}");
            assert!(!result.tool_result_fields.unwrap().contains_key("rtk_attempted"));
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
        (
            "cargo",
            r#"if [ -f hold-suite ]; then
    echo cargo >> launches
    echo 'test first ... FAILED'
    exec sleep 60
fi
if [ -f build-error ]; then echo 'native dependency DEMO_LIB not found' >&2; exit 101; fi
echo raw "$@""#,
        ),
        ("go", "echo raw \"$@\""),
        ("git", "echo raw \"$@\""),
        (
            "rtk",
            r#"case "$1" in
--version) echo "rtk 1.3.0" ;;
rewrite) echo "rtk $3"; exit 3 ;;
*) if [ -f hold-suite ]; then
       echo wrapper >> launches
       echo 'running suite'
       exec sleep 60
   fi
   if [ -f build-error ]; then echo 'failed to run custom build command' >&2; exit 101; fi
   if [ -f fail-rtk ]; then echo filtered failure; exit 17; fi
   echo filtered "$@" ;;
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
