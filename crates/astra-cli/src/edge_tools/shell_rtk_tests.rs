// RTK presentation requires authoritative descendant cleanup. This fixture
// exercises the Linux guarantee; other Unix hosts intentionally return raw
// output when that guarantee is unavailable. Use a fresh process for PATH/HOME.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn bash_uses_local_rtk_only_for_plain_foreground_commands() {
    use std::os::unix::fs::PermissionsExt;
    if let Some(root) = std::env::var_os("ASTRA_TEST_RTK_ROOT") {
        let dir = std::path::PathBuf::from(root);
        let tasks = crate::edge_tools::background_tasks::BackgroundTaskRegistry::new(
            dir.parent().unwrap().join("captures"),
        );
        let executor = test_executor_in(&dir).with_background_tasks(tasks.clone());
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
        std::fs::remove_file(dir.join("launches")).unwrap();

        // Active foreground release (Ctrl+B) on an un-yielded `cargo test`
        // can also enter promote; select raw Cargo before launch so live and
        // post-stop task_output keep early failures without rerunning.
        let control = astra_tools::detach::ForegroundWaitControl::default();
        let release_executor = test_executor_in(&dir)
            .with_background_tasks(tasks)
            .with_foreground_wait_control(control.clone());
        let releaser = tokio::spawn({
            let control = control.clone();
            async move {
                tokio::time::timeout(Duration::from_secs(5), async {
                    while !control.is_active() {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("foreground wait became active");
                control.release();
            }
        });
        let released = release_executor
            .execute_with_metadata("bash", &serde_json::json!({"command":"cargo test"}))
            .await;
        releaser.await.unwrap();
        let released_fields = released.tool_result_fields.as_ref().unwrap();
        assert_eq!(released_fields["bash_detached"], true);
        assert!(!released_fields.contains_key("rtk_filtered"));
        let released_id = released_fields["background_task_id"]
            .as_str()
            .expect("promoted running suite");
        let mut released_activity = release_executor
            .background_tasks
            .output_activity(released_id)
            .unwrap();
        tokio::time::timeout(
            Duration::from_secs(5),
            released_activity.wait_for(|revision| *revision > 0),
        )
        .await
        .expect("released suite published progress")
        .unwrap();
        let released_task = serde_json::json!({"task_id": released_id});
        let released_live = release_executor
            .execute_with_metadata("task_output", &released_task)
            .await;
        let released_stopped = release_executor
            .execute_with_metadata("task_stop", &released_task)
            .await;
        assert!(!released_stopped.is_error, "{released_stopped:?}");
        let released_terminal = tokio::time::timeout(
            Duration::from_secs(10),
            release_executor
                .background_tasks
                .subscription(released_id)
                .unwrap()
                .wait(),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            !released_terminal
                .tool_result_fields
                .as_ref()
                .unwrap()
                .contains_key("rtk_filtered")
        );
        let released_final = release_executor
            .execute_with_metadata("task_output", &released_task)
            .await;
        for output in [released_live, released_final] {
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
        // natural exit. Commands that can hand off keep the original stderr.
        std::fs::write(dir.join("build-error"), "").unwrap();
        for args in [
            serde_json::json!({"command":"cargo check","yield_time_ms":30_000}),
            serde_json::json!({"command":"cargo check"}),
        ] {
            let failed = executor.execute_with_metadata("bash", &args).await;
            assert!(
                failed.is_error
                    && failed
                        .output
                        .contains("native dependency DEMO_LIB not found"),
                "{args}: {failed:?}"
            );
            assert_eq!(failed.tool_result_fields.unwrap()["exit_code"], 101);
        }
        std::fs::remove_file(dir.join("build-error")).unwrap();

        let probes = dir.parent().unwrap().join(".local/bin/probes");
        assert!(
            !probes.exists(),
            "handoffs and failures must not launch RTK"
        );

        // Both real executor configurations run Cargo exactly once. Filter only
        // successful complete output, leaving the task reader on original bytes.
        let foreground_only = test_executor_in(&dir);
        for owner in [&executor, &foreground_only] {
            for command in ["cargo test", "cargo check"] {
                let result = owner
                    .execute_with_metadata("bash", &serde_json::json!({"command":command}))
                    .await;
                assert!(result.output.contains("compact"), "{result:?}");
                let fields = result.tool_result_fields.unwrap();
                assert_eq!(fields["rtk_filtered"], true);
                assert_eq!(fields["exit_code"], 0);
                if owner.shell_task_controls_available() {
                    assert_eq!(fields["task_output_retained"], true);
                    let id = fields["task_id"].as_str().unwrap();
                    assert!(result.output.contains(id));
                    let raw = owner
                        .execute_with_metadata("task_output", &serde_json::json!({"task_id":id}))
                        .await;
                    assert!(raw.output.contains("raw diagnostics"), "{raw:?}");
                } else {
                    assert!(!fields.contains_key("task_output_retained"));
                }
            }
        }
        assert_eq!(std::fs::read_to_string(probes).unwrap(), "probe\n");
        let timed = executor
            .execute_with_metadata(
                "bash",
                &serde_json::json!({"command":"cargo test","yield_time_ms":30000}),
            )
            .await;
        assert!(timed.output.contains("compact"), "{timed:?}");
        assert_eq!(timed.tool_result_fields.unwrap()["rtk_filtered"], true);
        for args in [
            serde_json::json!({"command":"cargo check","yield_time_ms":0}),
            serde_json::json!({"command":"cargo test","stdin":true}),
        ] {
            let result = executor.execute_with_metadata("bash", &args).await;
            let terminal = if let Some(id) = result
                .tool_result_fields
                .as_ref()
                .and_then(|f| f.get("background_task_id"))
                .and_then(|v| v.as_str())
            {
                executor
                    .background_tasks
                    .subscription(id)
                    .unwrap()
                    .wait()
                    .await
                    .unwrap()
            } else {
                std::sync::Arc::new(result)
            };
            assert!(terminal.output.contains("raw diagnostics"), "{terminal:?}");
            assert!(
                !terminal
                    .tool_result_fields
                    .as_ref()
                    .unwrap()
                    .contains_key("rtk_filtered")
            );
        }
        // A failed, hung, or marginally shorter filter must leave a usable
        // raw result. The reader notice alone would outweigh the last saving.
        for mode in ["failed", "timeout", "marginal"] {
            std::fs::write(dir.join("filter-mode"), mode).unwrap();
            let fallback = executor
                .execute_with_metadata("bash", &serde_json::json!({"command":"cargo test"}))
                .await;
            assert!(
                !fallback.is_error && fallback.output.contains("fallback original"),
                "{mode}: {fallback:?}"
            );
            let fields = fallback.tool_result_fields.unwrap();
            assert_eq!(fields["exit_code"], 0);
            assert!(!fields.contains_key("rtk_filtered"));
        }
        std::fs::write(dir.join("filter-mode"), "timeout").unwrap();
        let timed = executor
            .execute_with_metadata(
                "bash",
                &serde_json::json!({"command":"cargo test","yield_time_ms":350}),
            )
            .await;
        assert!(timed.output.contains("fallback original"), "{timed:?}");
        let fields = timed.tool_result_fields.unwrap();
        assert_eq!(fields["exit_code"], 0);
        assert!(!fields.contains_key("background_task_id"));
        // Release after Cargo exits but before the filter can report success.
        std::fs::write(dir.join("filter-mode"), "release").unwrap();
        let marker = dir.parent().unwrap().join(".local/bin/filtering");
        let release = async {
            while !marker.exists() {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            assert!(control.release());
            std::fs::remove_file(marker).unwrap();
        };
        let args = serde_json::json!({"command":"cargo test"});
        let (completed, released) = tokio::join!(
            release_executor.execute_with_metadata("bash", &args),
            tokio::time::timeout(Duration::from_secs(5), release)
        );
        released.expect("filter started");
        assert!(completed.output.contains("fallback original release"));
        let fields = completed.tool_result_fields.unwrap();
        assert_eq!(fields["exit_code"], 0);
        assert!(!fields.contains_key("rtk_filtered"));
        assert!(!fields.contains_key("background_task_id"));
        std::fs::remove_file(dir.join("filter-mode")).unwrap();
        #[cfg(target_os = "linux")]
        {
            std::fs::write(dir.join("leave-child"), "").unwrap();
            let cleaned = executor
                .execute_with_metadata("bash", &serde_json::json!({"command":"cargo test"}))
                .await;
            assert!(
                cleaned.output.contains("Child processes were terminated"),
                "{cleaned:?}"
            );
            assert!(
                !cleaned
                    .tool_result_fields
                    .unwrap()
                    .contains_key("rtk_filtered")
            );
            std::fs::remove_file(dir.join("leave-child")).unwrap();
        }
        for (command, expected) in [
            ("git status", "raw status"),
            ("go test ./...", "raw test ./..."),
            ("git diff", "raw diff"),
            ("cargo test --lib", "raw test --lib"),
            ("cargo check | cat", "raw check"),
        ] {
            let result = foreground_only
                .execute_with_metadata("bash", &serde_json::json!({"command":command}))
                .await;
            assert!(result.output.contains(expected), "{command}: {result:?}");
            assert!(
                !result
                    .tool_result_fields
                    .unwrap()
                    .contains_key("rtk_filtered")
            );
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
if [ -f leave-child ]; then sleep 10 </dev/null >/dev/null 2>&1 & fi
if [ -f filter-mode ]; then echo "fallback original $(cat filter-mode)"; else echo raw "$@" raw diagnostics; fi
printf "%0512d\n" 0"#,
        ),
        ("go", "echo raw \"$@\""),
        ("git", "echo raw \"$@\""),
        (
            "rtk",
            r#"case "$1" in
--version) echo probe >> "${0%/*}/probes"; echo "rtk 1.3.0" ;;
pipe) case "$3" in cargo-test|log) ;; *) exit 1 ;; esac
      input=$(cat)
      case "$input" in
        *failed*) echo bad; exit 17 ;;
        *timeout*) exec sleep 5 ;;
        *release*) marker="${0%/*}/filtering"; touch "$marker"
                   while [ -f "$marker" ]; do sleep 0.01; done
                   echo compact ;;
        *marginal*) printf "%0500d" 0 ;;
        *"raw diagnostics"*) echo compact ;;
        *) exit 1 ;;
      esac ;;
*) exit 1 ;;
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
    std::fs::remove_file(bin.join("probes")).unwrap();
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
