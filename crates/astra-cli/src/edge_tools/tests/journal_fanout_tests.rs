use super::{ToolExecutor, fanout_test_context, test_spawner};
use crate::edge_tools::{ToolExecutionOutcome, background_tasks::BackgroundTaskRegistry};
use astra_services::session_journal::{JournalDirGuard, JournalEvent, JournalWriter};
use serde_json::{Value, json};

fn append_group(session: &str, parent: &str, group: &str, output: &str) {
    append_slots(session, parent, group, output, true);
}

fn append_slots(session: &str, parent: &str, group: &str, output: &str, finish_both: bool) {
    let writer = JournalWriter::new(session).unwrap();
    for index in [1, 0] {
        let agent = format!("agent-{parent}-{index}");
        let run = format!("run-{parent}-{index}");
        let slot = json!({"group_id":group,"target_count":2,"slot_index":index,"slot_id":format!("review-{index}")});
        writer
            .append(&JournalEvent::agent_spawned_with_fanout(
                Some(session),
                &agent,
                &run,
                parent,
                "general-purpose",
                "Review",
                None,
                false,
                Some(&slot),
                None,
            ))
            .unwrap();
        writer
            .append(
                &JournalEvent::transcript_item(
                    session,
                    &run,
                    &agent,
                    1,
                    &json!({"role":"assistant","content":"transcript evidence"}),
                )
                .unwrap(),
            )
            .unwrap();
        if !finish_both && index == 1 {
            continue;
        }
        let mut terminal = JournalEvent::agent_terminated(
            Some(session),
            &agent,
            &run,
            "general-purpose",
            "completed",
            Some("normal"),
            None,
            0,
            0,
            0,
            10,
            None,
        );
        if index == 0 {
            terminal.metadata.as_mut().unwrap()["full_text"] = json!(output);
        }
        writer.append(&terminal).unwrap();
    }
}

#[tokio::test]
async fn journal_fanout_pages_redacted_results_with_same_named_shell_and_fresh_or_no_spawner() {
    let dir = crate::tests::test_temp_dir();
    let _guard = JournalDirGuard::new(dir.path());
    let session = "paged-fanout";
    let tasks = BackgroundTaskRegistry::new(dir.path().to_owned());
    let stdout = dir.path().join("stdout");
    let stderr = dir.path().join("stderr");
    std::fs::write(&stdout, "shell evidence").unwrap();
    std::fs::write(&stderr, "").unwrap();
    let mut task = tasks
        .start_shell(
            "inspect",
            (stdout, stderr, None),
            true,
            false,
            None,
            |_, _| async { ToolExecutionOutcome::ok("shell evidence".into()) },
        )
        .unwrap();
    task.wait().await.unwrap();
    let group = task.id;
    let secret = "journal-page-sensitive-value";
    let raw = format!(
        "{} --token \"{secret}\" end\n{}",
        "a".repeat(8180),
        "界\"\n".repeat(15_000)
    );
    let safe = astra_text_utils::credential_redaction::redact_credentials_for_display(&raw).0;
    assert!(!safe.contains(secret));
    append_group(session, "old", &group, &raw);
    for fresh in [false, true] {
        let mut executor = ToolExecutor::new(dir.path())
            .with_background_tasks(tasks.clone())
            .with_active_session_id(session);
        if fresh {
            executor = executor.with_spawn_context(fanout_test_context(test_spawner()));
        }
        // Use production surface filtering, not the cfg(test) full catalog.
        let catalog = crate::edge_tools::local_tool_schemas();
        executor.set_current_tool_surface(&catalog, Default::default());
        if !fresh {
            let schemas = executor.current_visible_tool_schemas_snapshot();
            let schema = schemas
                .iter()
                .find(|s| s["function"]["name"] == "agent_fanout")
                .unwrap();
            let properties = &schema["function"]["parameters"]["properties"];
            assert_eq!(properties["action"]["enum"], json!(["get_results"]));
            assert!(properties.get("slots").is_none());
            assert!(
                executor
                    .accept_server_tool_surface_admission("agent_fanout")
                    .is_ok()
            );
            // Well-formed mutations must fail on binding, not argument shape.
            for args in [
                json!({"action":"start", "target_count":1, "slots":[{"description":"Review", "prompt":"Review changes"}]}),
                json!({"action":"stop_slot", "group_id":group, "slot_index":0}),
                json!({"action":"stop_group", "group_id":group}),
            ] {
                let denied = executor.execute_with_metadata("agent_fanout", &args).await;
                assert!(denied.is_error, "{args}");
                assert_eq!(
                    denied.tool_result_fields.unwrap()["error_kind"],
                    astra_core::ErrorKind::ToolBinding.as_str()
                );
            }
        }
        let shell = executor
            .execute("task_output", &json!({"task_id":group}))
            .await;
        let shell: Value = serde_json::from_str(&shell).unwrap();
        assert_eq!(shell["kind"], "shell", "{shell}");
        assert!(shell["output"].as_str().unwrap().contains("shell evidence"));
        let alias = executor
            .execute("task_output", &json!({"task_id":"run-old-1"}))
            .await;
        let alias: Value = serde_json::from_str(&alias).unwrap();
        assert_eq!(alias["task_id"], group);
        assert!(alias["output"].as_str().unwrap().contains("agent-old-0"));
        let mut args = json!({"action":"get_results", "group_id":group, "max_bytes":65536});
        let result =
            astra_tools::ToolExecutor::execute_with_metadata(&executor, "agent_fanout", &args)
                .await;
        assert_eq!(
            astra_tools::model_result_presentation(result.metadata.as_ref()),
            astra_tools::ModelResultPresentation::SourceBounded
        );
        let preview = result.output;
        assert!(preview.len() < 65_536 && !preview.contains(secret));
        let preview: Value = serde_json::from_str(&preview).unwrap();
        let rows = preview["recovered_slots"].as_array().unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[1]["result"], "transcript evidence");
        assert_eq!(rows[0]["result_bytes"], safe.len());
        assert!(rows[0]["next_call"].is_string());
        let mut assembled = rows[0]["result"].as_str().unwrap().to_owned();
        args["slot_index"] = json!(0);
        args["max_bytes"] = json!(16385);
        let first_offset = assembled.len();
        while assembled.len() < safe.len() {
            let start = assembled.len();
            args["offset"] = json!(start);
            let result =
                astra_tools::ToolExecutor::execute_with_metadata(&executor, "agent_fanout", &args)
                    .await;
            assert!(!result.is_error);
            assert_eq!(
                astra_tools::model_result_presentation(result.metadata.as_ref()),
                astra_tools::ModelResultPresentation::SourceBounded
            );
            let page = result.output;
            if start == first_offset {
                assert!(
                    astra_turn_core::tool_result_sanitize::truncate_tool_result_for_model(
                        "agent_fanout",
                        &page
                    ) != page,
                    "the fixture must exercise lossy generic presentation"
                );
            }
            assert!(!page.contains(secret));
            let page: Value = serde_json::from_str(&page).unwrap();
            let rows = page["recovered_slots"].as_array().unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0]["result_start_offset"], start);
            assembled.push_str(rows[0]["result"].as_str().unwrap());
            assert!(assembled.len() > start);
            assert_eq!(rows[0]["result_end_offset"], assembled.len());
            assert_eq!(
                rows[0]["next_call"].is_string(),
                assembled.len() < safe.len()
            );
        }
        assert!(assembled == safe);
    }
}

#[tokio::test]
async fn journal_fanout_keeps_confirmed_slots_after_an_interrupted_write() {
    let dir = crate::tests::test_temp_dir();
    let _guard = JournalDirGuard::new(dir.path());
    let session = "interrupted-fanout";
    append_slots(session, "parent", "review", "confirmed evidence", false);
    let executor = ToolExecutor::new(dir.path()).with_active_session_id(session);
    executor.set_current_tool_surface(&crate::edge_tools::local_tool_schemas(), Default::default());
    let output = executor
        .execute(
            "agent_fanout",
            &json!({"action":"get_results", "group_id":"review"}),
        )
        .await;
    let group: Value = serde_json::from_str(&output).unwrap();
    assert_eq!(group["status"], "unavailable");
    assert_eq!(group["observed_terminal_slots"], 1);
    assert_eq!(group["recovered_slots"][0]["result"], "confirmed evidence");
    assert_eq!(group["recovered_slots"][1]["status"], "unavailable");
    assert!(!output.contains("transcript evidence"));
    let page = executor
        .execute(
            "agent_fanout",
            &json!({"action":"get_results", "group_id":"review", "slot_index":0, "offset":10}),
        )
        .await;
    let page: Value = serde_json::from_str(&page).unwrap();
    assert_eq!(page["recovered_slots"][0]["result"], "evidence");
}

#[tokio::test]
async fn journal_fanout_resumable_slot_preserves_confirmed_sibling_until_completion() {
    let dir = crate::tests::test_temp_dir();
    let _guard = JournalDirGuard::new(dir.path());
    let session = "resumable-group";
    append_slots(session, "parent", "review", "confirmed evidence", false);
    let writer = JournalWriter::new(session).unwrap();
    let executor = ToolExecutor::new(dir.path())
        .with_background_tasks(BackgroundTaskRegistry::new(dir.path().to_owned()))
        .with_active_session_id(session);
    let args = json!({"action":"get_results", "group_id":"review"});
    for status in ["paused", "waiting", "completed"] {
        let mut event = JournalEvent::agent_terminated(
            Some(session),
            "agent-parent-1",
            "run-parent-1",
            "general-purpose",
            status,
            None,
            None,
            0,
            0,
            0,
            10,
            None,
        );
        event.metadata.as_mut().unwrap()["full_text"] = json!("only after completion");
        writer.append(&event).unwrap();
        let output = executor.execute("agent_fanout", &args).await;
        let group: Value = serde_json::from_str(&output).unwrap();
        assert_eq!(group["recovered_slots"][0]["result"], "confirmed evidence");
        assert_eq!(group["recovered_slots"][1]["status"], status);
        if status == "completed" {
            assert_eq!(group["status"], "completed");
            assert_eq!(group["observed_terminal_slots"], 2);
            assert_eq!(
                group["recovered_slots"][1]["result"],
                "only after completion"
            );
        } else {
            assert_eq!(group["status"], "unavailable");
            assert_eq!(group["observed_terminal_slots"], 1);
            assert!(group["recovered_slots"][1]["result"].is_null());
            assert!(
                !output.contains("transcript evidence")
                    && !output.contains("only after completion")
            );
        }
        let snapshot = executor
            .execute_with_metadata("task_output", &json!({"task_id":"review"}))
            .await;
        assert!(snapshot.output.contains("confirmed evidence"));
        assert!(
            !snapshot
                .tool_result_fields
                .unwrap()
                .contains_key("work_unit_observation")
        );
    }
}

#[test]
fn journal_fanout_scan_stops_before_next_record_on_cancel() {
    use astra_services::session_journal::projection::{LocalJournalSource, ProjectionCursor};
    let dir = crate::tests::test_temp_dir();
    let _guard = JournalDirGuard::new(dir.path());
    let session = "cancel-scan";
    append_group(session, "parent", "review", "evidence");
    let source = LocalJournalSource::new(session).unwrap();
    let cancel = tokio_util::sync::CancellationToken::new();
    let mut visited = 0;
    let error = source
        .refresh(
            &mut ProjectionCursor::default(),
            &mut visited,
            &cancel,
            |_| true,
            |count, _, _| {
                *count += 1;
                cancel.cancel();
            },
        )
        .unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::Interrupted);
    assert_eq!(visited, 1);
}

#[cfg(unix)]
#[tokio::test]
async fn journal_fanout_cancelled_reader_releases_channel_while_writer_is_locked() {
    use astra_services::session_journal::journal_file_path;
    use tokio::time::{Duration, timeout};
    let dir = crate::tests::test_temp_dir();
    let _guard = JournalDirGuard::new(dir.path());
    let session = "locked-group";
    append_group(session, "first", "review", "old evidence");
    let executor = ToolExecutor::new(dir.path()).with_active_session_id(session);
    let path = journal_file_path(session);
    let writer = std::fs::File::open(&path).unwrap();
    fs2::FileExt::lock_exclusive(&writer).unwrap();
    let args = json!({"action":"get_results", "group_id":"review"});
    let cancel = tokio_util::sync::CancellationToken::new();
    let read = executor.execute_with_metadata_cancelable("agent_fanout", &args, Some(&cancel));
    let interrupt = async {
        tokio::time::sleep(Duration::from_millis(30)).await;
        cancel.cancel();
    };
    let (result, _) = timeout(Duration::from_secs(2), async {
        tokio::join!(read, interrupt)
    })
    .await
    .unwrap();
    assert!(result.is_error);
    assert_eq!(
        result.tool_result_fields.unwrap()["error_kind"],
        "cancelled"
    );
    std::fs::rename(&path, dir.path().join("locked")).unwrap();
    append_group(session, "second", "review", "new evidence");
    let recovered = timeout(
        Duration::from_secs(2),
        executor.execute("agent_fanout", &args),
    )
    .await
    .unwrap();
    assert!(recovered.contains("new evidence") && !recovered.contains("old evidence"));
    drop(writer);
}

#[cfg(unix)]
#[tokio::test]
#[ignore = "process-global byte counters; run via make test-agent-continuity"]
async fn journal_fanout_incremental_work() {
    use astra_core::history_work::{HistoryWorkSite, HistoryWorkSnapshot};
    use astra_services::session_journal::journal_file_path;
    let dir = crate::tests::test_temp_dir();
    let _guard = JournalDirGuard::new(dir.path());
    let session = "long-fanout";
    let writer = JournalWriter::new(session).unwrap();
    let path = journal_file_path(session);
    let unrelated = JournalEvent::transcript_item(
        session,
        "other",
        "other-agent",
        1,
        &json!({"role":"assistant","content":"unrelated history ".repeat(256)}),
    )
    .unwrap();
    writer.append_bulk(&vec![unrelated.clone(); 1024]).unwrap();
    // Distinct runs, not copies of one key, cross the retained index limit.
    let history = (0..8200)
        .map(|n| {
            JournalEvent::transcript_item(
                session,
                &format!("run-{n}"),
                "root",
                1,
                &json!({"role":"assistant","content":"other"}),
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    writer.append_bulk(&history).unwrap();
    append_group(session, "older", "other-group", "other evidence");
    append_group(session, "parent", "review", &"0123456789".repeat(1024));
    let executor = ToolExecutor::new(dir.path()).with_active_session_id(session);
    let page = async |offset: usize| {
        let output = executor.execute("agent_fanout", &json!({"action":"get_results", "group_id":"review", "slot_index":0, "offset":offset, "max_bytes":10})).await;
        let body: Value = serde_json::from_str(&output).unwrap();
        assert_eq!(body["recovered_slots"][0]["result"], "0123456789");
        assert_eq!(body["recovered_slots"][0]["result_start_offset"], offset);
    };
    let before = HistoryWorkSnapshot::capture();
    tokio::join!(page(0), page(10), page(20));
    let cold = HistoryWorkSnapshot::capture();
    let length = std::fs::metadata(&path).unwrap().len();
    let site = HistoryWorkSite::SessionJournalAppendDeltaRead;
    let scanned = cold.delta_since(&before).measurement(site).bytes;
    assert!(
        (length..2 * length).contains(&scanned),
        "one scan plus matched records: {scanned} vs {length}"
    );
    for n in 3..35 {
        page(n * 10).await;
    }
    let warm = HistoryWorkSnapshot::capture();
    assert_eq!(warm.delta_since(&cold).measurement(site).bytes, 0);
    writer.append(&unrelated).unwrap();
    page(350).await;
    let appended = std::fs::metadata(&path).unwrap().len() - length;
    let end = HistoryWorkSnapshot::capture();
    assert_eq!(end.delta_since(&warm).measurement(site).bytes, appended);
    assert_eq!(
        end.delta_since(&before)
            .measurement(HistoryWorkSite::SessionJournalFullRead)
            .events,
        0
    );
    let other = executor
        .execute(
            "agent_fanout",
            &json!({"action":"get_results","group_id":"other-group"}),
        )
        .await;
    assert!(other.contains("other evidence"));
    page(360).await;
    append_group(session, "conflicting", "review", "wrong evidence");
    let conflict = executor
        .execute_with_metadata(
            "agent_fanout",
            &json!({"action":"get_results","group_id":"review"}),
        )
        .await;
    assert!(conflict.is_error && !conflict.output.contains("wrong evidence"));
}

#[tokio::test]
async fn journal_fanout_refreshes_after_partial_append_replacement_and_reuse() {
    use astra_services::session_journal::journal_file_path;
    use std::io::Write;
    let dir = crate::tests::test_temp_dir();
    let _guard = JournalDirGuard::new(dir.path());
    let session = "changed-fanout";
    let path = journal_file_path(session);
    append_group(session, "old", "review", "old evidence");
    let executor = ToolExecutor::new(dir.path()).with_active_session_id(session);
    let args = json!({"action":"get_results", "group_id":"review"});
    let read = || executor.execute("agent_fanout", &args);
    assert!(read().await.contains("old evidence"));
    let old = std::fs::read_to_string(&path).unwrap();
    let replacement = dir.path().join("replacement");
    std::fs::write(&replacement, old.replace("old evidence", "new evidence")).unwrap();
    std::fs::rename(replacement, &path).unwrap();
    assert!(read().await.contains("new evidence"));
    let duplicate = old
        .lines()
        .find(|line| line.contains("fanout_slot"))
        .unwrap();
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap();
    file.write_all(duplicate.as_bytes()).unwrap();
    assert!(
        read().await.contains("new evidence"),
        "unterminated events are not committed"
    );
    file.write_all(b"\n").unwrap();
    assert!(!read().await.contains("new evidence"));
    std::fs::write(&path, old).unwrap();
    assert!(read().await.contains("old evidence"));
    append_group(session, "another-parent", "review", "conflict");
    let rejected = executor.execute_with_metadata("agent_fanout", &args).await;
    assert!(
        rejected.is_error
            && !rejected.output.contains("evidence")
            && !rejected.output.contains("conflict")
    );
}

#[tokio::test]
async fn journal_fanout_warm_group_respects_event_time_and_conflicting_run_ownership() {
    let dir = crate::tests::test_temp_dir();
    let _guard = JournalDirGuard::new(dir.path());
    let session = "late-completion";
    append_group(session, "original", "review", "confirmed");
    let writer = JournalWriter::new(session).unwrap();
    let executor = ToolExecutor::new(dir.path()).with_active_session_id(session);
    let args = json!({"action":"get_results", "group_id":"review", "slot_index":0});
    let read = || executor.execute_with_metadata("agent_fanout", &args);
    assert!(read().await.output.contains("confirmed"));
    let mut events = astra_services::session_journal::read_journal(session).unwrap();
    let terminal = events
        .iter_mut()
        .find(|e| {
            e.metadata
                .as_ref()
                .is_some_and(|m| m["full_text"] == "confirmed")
        })
        .unwrap();
    let ts = terminal.ts.clone();
    terminal.ts = "1970-01-01T00:00:00Z".into();
    terminal.metadata.as_mut().unwrap()["full_text"] = json!("late arrival");
    writer.append(terminal).unwrap();
    assert!(read().await.output.contains("confirmed"));
    terminal.ts = ts;
    writer.append(terminal).unwrap();
    assert!(read().await.output.contains("late arrival"));
    let spawn = events
        .iter_mut()
        .find(|e| {
            e.metadata
                .as_ref()
                .is_some_and(|m| m["fanout_slot"]["slot_index"] == 0)
        })
        .unwrap();
    spawn.metadata.as_mut().unwrap()["fanout_slot"]["group_id"] = json!("conflict");
    writer.append(spawn).unwrap();
    let rejected = read().await;
    assert!(rejected.is_error && !rejected.output.contains("late arrival"));
}

#[tokio::test]
async fn journal_fanout_rejects_ambiguous_foreign_invalid_and_disallowed_reads() {
    let dir = crate::tests::test_temp_dir();
    let _guard = JournalDirGuard::new(dir.path());
    let session = "bounded-fanout";
    append_group(session, "one", "review", "old evidence");
    append_group("foreign", "other", "foreign-only", "foreign evidence");
    let args = json!({"action":"get_results", "group_id":"review"});
    let mut executor = ToolExecutor::new(dir.path()).with_active_session_id(session);
    for invalid in [
        json!({"offset":4}),
        json!({"slot_index":2}),
        json!({"max_bytes":1}),
    ] {
        let mut request = args.clone();
        request
            .as_object_mut()
            .unwrap()
            .extend(invalid.as_object().unwrap().clone());
        let result = executor
            .execute_with_metadata("agent_fanout", &request)
            .await;
        assert!(result.is_error && !result.output.contains("old evidence"));
    }
    let missing = executor
        .execute_with_metadata(
            "agent_fanout",
            &json!({"action":"get_results", "group_id":"foreign-only"}),
        )
        .await;
    assert!(missing.is_error && !missing.output.contains("foreign evidence"));
    assert_eq!(
        missing.tool_result_fields.unwrap()["error_kind"],
        astra_core::ErrorKind::ToolBinding.as_str()
    );
    executor.set_current_visible_tool_schemas(&[]);
    assert!(
        executor
            .execute_with_metadata("agent_fanout", &args)
            .await
            .is_error
    );
    executor.install_default_test_visible_surface();
    executor.set_read_only_execution();
    assert!(
        executor
            .execute_with_metadata("agent_fanout", &args)
            .await
            .is_error
    );
    append_group(session, "two", "review", "new evidence");
    let executor = ToolExecutor::new(dir.path())
        .with_active_session_id(session)
        .with_spawn_context(fanout_test_context(test_spawner()));
    let ambiguous = executor.execute_with_metadata("agent_fanout", &args).await;
    assert!(ambiguous.is_error && !ambiguous.output.contains("evidence"));
    assert!(
        !executor
            .task_output(&json!({"task_id":"review"}))
            .await
            .contains("session_journal")
    );
}
