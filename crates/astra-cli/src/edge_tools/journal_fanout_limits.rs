use super::*;
use astra_services::session_journal::{JournalDirGuard, JournalWriter};

const SESSION: &str = "bounded-fanout-scan";

fn spawn(group: &str, slot: usize) -> JournalEvent {
    JournalEvent::agent_spawned_with_fanout(
        Some(SESSION),
        &format!("agent-{slot}"),
        &format!("run-{slot}"),
        "parent",
        "general-purpose",
        "Review",
        None,
        false,
        Some(&json!({"group_id":group, "target_count":2, "slot_index":slot})),
        None,
    )
}

fn transcript(run: &str, agent: &str) -> JournalEvent {
    JournalEvent::transcript_item(
        SESSION,
        run,
        agent,
        1,
        &json!({"role":"assistant", "content":"confirmed"}),
    )
    .unwrap()
}

fn terminal(slot: usize) -> JournalEvent {
    JournalEvent::agent_terminated(
        Some(SESSION),
        &format!("agent-{slot}"),
        &format!("run-{slot}"),
        "general-purpose",
        "completed",
        Some("normal"),
        None,
        0,
        0,
        0,
        10,
        None,
    )
}

#[test]
fn journal_fanout_scan_caps_unrelated_entries_before_lookup() {
    let dir = crate::tests::test_temp_dir();
    let _guard = JournalDirGuard::new(dir.path());
    let writer = JournalWriter::new(SESSION).unwrap();
    writer.append(&transcript("other", "agent")).unwrap();
    let source = LocalJournalSource::new(SESSION).unwrap();
    let mut index = Index::default();
    source
        .refresh(
            &mut ProjectionCursor::default(),
            &mut index,
            &CancellationToken::new(),
            fanout_event,
            |index, pos, mut event| {
                for n in 0..MAX_SCAN_ENTRIES + 100 {
                    event.transcript_item.as_mut().unwrap().run_id = format!("other-{n}");
                    index.insert(pos, event.clone(), "run-1");
                    assert!(index.entries() <= MAX_SCAN_ENTRIES);
                }
                index.insert(pos, spawn("review", 1), "run-1");
            },
        )
        .unwrap();
    assert!(index.overflow);
    assert_eq!(index.entries(), 1);
    assert_eq!(index.aliases["run-1"].as_deref(), Some("review"));
}

#[tokio::test]
async fn journal_fanout_overflow_joins_earlier_receipts_and_checks_prior_conflicts() {
    let dir = crate::tests::test_temp_dir();
    let _guard = JournalDirGuard::new(dir.path());
    let writer = JournalWriter::new(SESSION).unwrap();
    writer
        .append_bulk(&[
            spawn("review", 0),
            terminal(0),
            transcript("run-0", "agent-0"),
            transcript(&"x".repeat(MAX_INDEX_KEY_BYTES + 1), "unrelated"),
            terminal(1),
            transcript("run-1", "agent-1"),
            spawn("review", 1),
        ])
        .unwrap();
    let executor = ToolExecutor::new(dir.path()).with_active_session_id(SESSION);
    let read = || executor.read_journal_group("run-1".into(), true, |g| g.status);
    assert!(matches!(read().await, Ok(Some(WorkUnitStatus::Completed))));
    {
        let cache = executor.journal_results.0.state.lock().await;
        let index = &cache.as_ref().unwrap().1.index;
        assert!(index.focused && !index.overflow);
        assert_eq!(index.transcripts.len(), 2);
    }
    // The selected alias is still unique, but an earlier run in its group
    // has a second owner. This must fail on both warm and cold reads.
    writer.append(&spawn("other", 0)).unwrap();
    assert!(matches!(read().await, Err(ReadError::Identity)));
    assert!(matches!(read().await, Err(ReadError::Identity)));
}

#[tokio::test]
async fn journal_fanout_new_focused_member_rechecks_discarded_history() {
    let dir = crate::tests::test_temp_dir();
    let _guard = JournalDirGuard::new(dir.path());
    let writer = JournalWriter::new(SESSION).unwrap();
    writer
        .append_bulk(&[
            spawn("other", 1),
            spawn("review", 0),
            terminal(0),
            transcript("run-0", "agent-0"),
            transcript(&"x".repeat(MAX_INDEX_KEY_BYTES + 1), "unrelated"),
        ])
        .unwrap();
    let executor = ToolExecutor::new(dir.path()).with_active_session_id(SESSION);
    let read = || executor.read_journal_group("run-0".into(), true, |g| g.status);
    assert!(matches!(
        read().await,
        Ok(Some(WorkUnitStatus::Unavailable))
    ));
    writer.append(&spawn("review", 1)).unwrap();
    assert!(matches!(read().await, Err(ReadError::Identity)));
}
