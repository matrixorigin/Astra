//! Durable compressed history, readable through the selected Server introspect boundary.
use astra_services::session_artifact_store::{
    SessionArtifactJsonRecord, SessionArtifactJsonStore, SessionArtifactReference,
    SessionArtifactReferenceKind, artifact_window_arguments, read_artifact_window,
};
use astra_turn_types::{
    CONTEXT_HISTORY_ARTIFACT_KIND, CONTEXT_HISTORY_ARTIFACT_URI_PREFIX,
    CONTEXT_HISTORY_MANIFEST_ID_PREFIX, ContextHistoryArtifactV1,
};
use serde_json::Value;

pub(crate) const SOURCE_HISTORY_BYTES: u64 = astra_turn_types::MAX_CONTEXT_HISTORY_BYTES as u64;

/// A manifest is sufficient only while it still covers the removed prefix.
/// Otherwise capture the public conversation, including the live tail that
/// earlier duplicate references can point into.
pub(crate) struct HistorySource {
    pub handle: String,
    pub snapshot: Option<(String, ContextHistoryArtifactV1)>,
}

pub(crate) fn prepare_source(
    state: &crate::turn::agentic_loop::host::AgenticLoopState,
    permit: &crate::turn::canonical_commit::CanonicalRewritePermit,
    head: Option<&astra_turn_types::SessionContextHeadV1>,
    count: usize,
) -> Option<HistorySource> {
    let session = state.current_session_id.as_deref()?;
    let proof = state.canonical_rewrite_proof()?;
    if let Some(head) = head
        && let Some(len) = proof.unchanged_durable_prefix(permit)
        && count <= len
        && head.key.session_id == session
        && head.latest_manifest_root == proof.base_manifest_root()
        && head.total_canonical_bytes <= SOURCE_HISTORY_BYTES
        && let Ok((_, transcript)) = project_public_history(state.messages.get(..len)?)
        && transcript.len() <= astra_turn_types::MAX_CONTEXT_HISTORY_BYTES
    {
        return Some(HistorySource {
            handle: format!(
                "{CONTEXT_HISTORY_ARTIFACT_URI_PREFIX}{CONTEXT_HISTORY_MANIFEST_ID_PREFIX}{}",
                head.latest_manifest_root
            ),
            snapshot: None,
        });
    }
    let (size, transcript) = project_public_history(&state.messages).ok()?;
    let history =
        ContextHistoryArtifactV1::new(session, state.current_run_id.as_deref()?, size, transcript)
            .ok()?;
    let id = uuid::Uuid::new_v4().to_string();
    Some(HistorySource {
        handle: format!("{CONTEXT_HISTORY_ARTIFACT_URI_PREFIX}{id}"),
        snapshot: Some((id, history)),
    })
}

const SHORT_REF: &str = "ref-";

fn short_ref(handle: &str) -> String {
    use sha2::{Digest, Sha256};
    let digest = format!("{:x}", Sha256::digest(handle.as_bytes()));
    format!(
        "{CONTEXT_HISTORY_ARTIFACT_URI_PREFIX}{SHORT_REF}{:.16}",
        digest
    )
}

// Only typed summaries in the current conversation supply bindings. Never
// search user text, tool output, or storage for a plausible match.
fn summary_handles(history: &[Value]) -> impl Iterator<Item = &str> {
    use astra_turn_core::cloud::history_summary::{
        context_history_artifact_handles, history_summary_text,
    };
    history
        .iter()
        .filter_map(history_summary_text)
        .flat_map(context_history_artifact_handles)
}

/// Shorten only the disposable request view. Request-local summaries can
/// contain links not present in canonical history; leave those links intact.
pub(crate) fn project_history_refs(view: &mut [Value], history: &[Value]) {
    use astra_turn_core::cloud::history_summary::{
        context_history_artifact_links, history_summary_text,
    };
    let handles = std::cell::LazyCell::new(|| {
        summary_handles(history).collect::<std::collections::HashSet<_>>()
    });
    for message in view {
        let Some(text) = history_summary_text(message) else {
            continue;
        };
        let mut projected = String::new();
        let mut cursor = 0;
        for (start, handle) in context_history_artifact_links(text) {
            if !handles.contains(handle) {
                continue;
            }
            projected.push_str(&text[cursor..start]);
            projected.push_str(&short_ref(handle));
            cursor = start + handle.len();
        }
        if cursor > 0 {
            projected.push_str(&text[cursor..]);
            message["content"] = Value::String(projected);
        }
    }
}

pub(crate) fn expand_history_ref(args: &mut Value, history: &[Value]) {
    let Some(reference) = args.get("artifact").and_then(Value::as_str) else {
        return;
    };
    if !reference
        .strip_prefix(CONTEXT_HISTORY_ARTIFACT_URI_PREFIX)
        .is_some_and(|id| id.starts_with(SHORT_REF))
    {
        return;
    }
    let mut matches = summary_handles(history).filter(|handle| short_ref(handle) == reference);
    if let Some(handle) = matches.next()
        && matches.all(|other| other == handle)
    {
        args["artifact"] = Value::String(handle.to_owned());
    }
}

pub(crate) fn manifest_history_root(handle: &str) -> Option<&str> {
    handle
        .strip_prefix(CONTEXT_HISTORY_ARTIFACT_URI_PREFIX)?
        .strip_prefix(CONTEXT_HISTORY_MANIFEST_ID_PREFIX)
}

pub(crate) fn project_public_history(messages: &[Value]) -> Result<(usize, String), String> {
    let mut public = crate::turn::llm::model_origin::public_summary_history(messages)
        .map_err(|_| "Previous context contains invalid conversation evidence")?;
    // Live advisory frames can dwarf the evidence and describe a different
    // request. Keep the canonical transcript and summary input untouched.
    public.retain_mut(|message| {
        // Internal attribution belongs to the canonical ledger. In a text
        // page it looks like a credential and triggers a spurious warning.
        if message["role"] == "tool"
            && message
                .get(astra_turn_core::tool_result_storage::TOOL_RESULT_ARTIFACT_DESCRIPTOR_FIELD)
                .is_none()
            && let Some(fields) = message.as_object_mut()
        {
            fields.remove(astra_turn_core::tool_result_storage::TOOL_RESULT_RUN_ID_FIELD);
        }
        !astra_turn_types::runtime_authority_kind(message)
            .is_some_and(crate::turn::wire_assembly::is_advisory_snapshot_kind)
    });
    let count = public.len();
    let transcript = serde_json::to_string(&public).map_err(|error| error.to_string())?;
    Ok((count, transcript))
}

pub(crate) async fn resolve_manifest_request(
    pool: Option<&astra_core::SharedPool>,
    user_id: &str,
    session_id: &str,
    args: &Value,
) -> Result<String, String> {
    let handle = args["artifact"].as_str().ok_or("missing history handle")?;
    let root = manifest_history_root(handle).ok_or("invalid history handle")?;
    if astra_turn_core::cloud::history_summary::context_history_artifact_handles(handle).next()
        != Some(handle)
        || root.bytes().any(|byte| byte.is_ascii_uppercase())
    {
        return Err("Malformed history link. Copy the complete artifact URI exactly from the summary or previous page.".into());
    }
    let (offset, max_bytes) = artifact_window_arguments(args)?;
    let pool = pool.ok_or("Session history is unavailable")?;
    let key = crate::server::session::session_handlers::server_session_key(user_id, session_id);
    let history = astra_services::DatabaseSessionContextCoordinator::new(pool.clone())
        .materialize_owned_history(&key, root, SOURCE_HISTORY_BYTES)
        .await
        .map_err(|_| "Previous context is unavailable for this Session")?;
    let (_, transcript) = project_public_history(&history.messages)?;
    let page = history_window(handle, &transcript, args, offset, max_bytes)?;
    if offset == 0
        && args.get("find").is_none()
        && transcript.len() > max_bytes.min(16 * 1024)
        && let Some(tools) = snapshot_tools(&history.messages)
    {
        return Ok(format!(
            "Tool calls in this snapshot (excluding linked history): {tools}\n{page}"
        ));
    }
    Ok(page)
}

// The admitted manifest is already decoded. Give the model a bounded index
// without fetching any linked snapshots or parsing large tool outputs again.
fn snapshot_tools(messages: &[Value]) -> Option<String> {
    let mut names = std::collections::BTreeSet::new();
    for message in messages.iter().filter(|m| m["role"] == "assistant") {
        for call in message
            .get("tool_calls")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            let name = call["function"]["name"].as_str()?;
            if name.is_empty()
                || name.len() > 48
                || !name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
            {
                return None;
            }
            names.insert(name);
            if names.len() > 8 {
                return None;
            }
        }
    }
    (!names.is_empty()).then(|| names.into_iter().collect::<Vec<_>>().join(", "))
}

/// Inspect at most the first page of the serialized message array. Once a
/// tool result is available, leave subsequent user turns for the next read.
fn first_turn_end(prefix: &str) -> Option<(usize, &'static str)> {
    let mut rest = prefix.strip_prefix('[')?;
    let mut has_result = false;
    loop {
        let mut messages = serde_json::Deserializer::from_str(rest).into_iter::<Value>();
        // Keep the comma for the next page, even if that message is
        // too large to identify its role within the current budget.
        let boundary = prefix.len() - rest.len() - 1;
        let message = match messages.next()? {
            Ok(message) => message,
            Err(error) if has_result && error.is_eof() => {
                return Some((boundary, "The next message did not fit. "));
            }
            Err(_) => return None,
        };
        if has_result && astra_turn_types::is_human_user_message(&message) {
            return Some((
                boundary,
                "End of this turn. This snapshot may predate later user messages. ",
            ));
        }
        has_result |= astra_turn_types::tool_result_count(&message) > 0;
        rest = &rest[messages.byte_offset()..];
        if has_result && rest == "]" {
            return Some((prefix.len(), ""));
        }
        rest = rest.strip_prefix(',')?;
    }
}

fn history_window(
    handle: &str,
    transcript: &str,
    args: &Value,
    mut offset: usize,
    max_bytes: usize,
) -> Result<String, String> {
    let find = astra_turn_core::tool_result_storage::artifact_find(args)?;
    // A large replay can immediately exhaust the window that triggered
    // compaction. Keep the transcript intact and bound just this page.
    let limit = max_bytes.min(16 * 1024);
    let remaining = transcript
        .get(offset..)
        .ok_or("Invalid UTF-8 history offset")?;
    let opening_turn = || {
        let end = remaining.floor_char_boundary(limit.min(remaining.len()));
        first_turn_end(&remaining[..end])
    };
    let default_search = find.is_some() && args.get("max_bytes").is_none();
    let max_bytes = if default_search {
        limit.min(2048)
    } else {
        limit
    };
    let mut page_bytes = max_bytes;
    let mut hint = "";
    if let Some(needle) = find {
        let Some(hit) = remaining.find(needle) else {
            return Ok(format!(
                "No literal match in this history artifact from byte {offset}."
            ));
        };
        let before = astra_turn_core::tool_result_storage::literal_search_lookbehind(needle, limit);
        let start = remaining.ceil_char_boundary(hit.saturating_sub(before));
        // A literal can match the request before the call it describes.
        // Prefer the same bounded turn as a normal read when it contains
        // the hit. Never cross the cursor or override an explicit limit.
        let hit_end = hit + needle.len();
        if default_search
            && offset == 0
            && hit_end <= limit
            && let Some((end, boundary)) = opening_turn()
            && end >= hit_end
        {
            page_bytes = end - start;
            hint = boundary;
        }
        offset += start;
    } else {
        // A summary links backwards, whereas byte pagination moves forwards.
        // Keep the first page focused on that choice before replaying newer logs.
        if offset == 0 && remaining.len() > limit {
            (page_bytes, hint) = opening_turn().unwrap_or((limit, ""));
        }
        let lookahead = CONTEXT_HISTORY_ARTIFACT_URI_PREFIX.len()
            + CONTEXT_HISTORY_MANIFEST_ID_PREFIX.len()
            + 64;
        let end = remaining.floor_char_boundary((limit + lookahead).min(remaining.len()));
        let prefix = &remaining[..end];
        let mut links =
            astra_turn_core::cloud::history_summary::context_history_artifact_links(prefix);
        while let Some((start, link)) = links.next() {
            if link == handle {
                continue;
            }
            if start >= page_bytes {
                break;
            }
            if start + link.len() > page_bytes {
                if start == 0 {
                    return Err(format!(
                        "Increase max_bytes to at least {} to read this history link",
                        link.len()
                    ));
                }
                page_bytes = start;
                hint = "";
                break;
            }
            if offset == 0 || start == 0 {
                // The transcript is JSON, so the footer newline is escaped.
                // Keep both navigation choices together when the page allows.
                let end = start + link.len();
                (page_bytes, hint) = match links.next() {
                    Some((next, earliest))
                        if next + earliest.len() <= page_bytes
                            && prefix[end..next].strip_prefix(r"\n")
                                == Some(
                                    astra_turn_core::cloud_summary::EARLIEST_LINK.trim_start(),
                                ) =>
                    {
                        (
                            next + earliest.len(),
                            "For original evidence near the start, use Earliest linked history. For intermediate turns, follow the preceding link. The offset moves forward here. ",
                        )
                    }
                    _ => (
                        end,
                        "For evidence behind a previous summary, use its history link. The offset moves forward here. ",
                    ),
                };
                break;
            }
        }
    }
    let (window, total, next) = read_artifact_window(transcript, offset, page_bytes)?;
    let continuation = if next == total {
        "End of transcript.".into()
    } else {
        let search_hint = if args.get("question").is_some() && find.is_none() {
            "History pages ignore question. Use find with exact text to skip unrelated pages. "
        } else {
            ""
        };
        format!(
            "{hint}{search_hint}Later content in this same snapshot: offset={next}, max_bytes={max_bytes}."
        )
    };
    Ok(format!(
        "Bytes: [{offset}..{next}) of {total}\n\n{window}\n\n{continuation}"
    ))
}

pub(crate) async fn persist(
    store: &dyn SessionArtifactJsonStore,
    user_id: &str,
    artifact_id: &str,
    history: ContextHistoryArtifactV1,
) -> Result<(), String> {
    history
        .validate(&history.session_id)
        .map_err(str::to_owned)?;
    let session_id = history.session_id.clone();
    let record = SessionArtifactJsonRecord {
        artifact_id: artifact_id.into(),
        session_id: session_id.clone(),
        user_id: user_id.into(),
        artifact_kind: CONTEXT_HISTORY_ARTIFACT_KIND.into(),
        source: Some("context_compaction".into()),
        turn: None,
        round: None,
        content: serde_json::to_value(history).map_err(|e| e.to_string())?,
        metadata: None,
        references: vec![SessionArtifactReference {
            kind: SessionArtifactReferenceKind::SessionTranscript,
            reference_id: session_id,
        }],
    };
    store
        .persist_json_artifact(record)
        .await
        .map_err(|e| e.to_string())?;
    Ok(())
}

pub(crate) async fn resolve_request(
    store: Option<&dyn SessionArtifactJsonStore>,
    user_id: &str,
    session_id: &str,
    args: &Value,
) -> Result<String, String> {
    let handle = args
        .get("artifact")
        .and_then(Value::as_str)
        .ok_or("context history artifact must be a string handle")?;
    if handle
        .strip_prefix(CONTEXT_HISTORY_ARTIFACT_URI_PREFIX)
        .is_some_and(|id| id.starts_with(SHORT_REF))
    {
        return Err(
            "Unknown or ambiguous history reference. Use the exact link in the current summary."
                .into(),
        );
    }
    let id = handle
        .strip_prefix(CONTEXT_HISTORY_ARTIFACT_URI_PREFIX)
        .filter(|id| uuid::Uuid::parse_str(id).is_ok())
        .ok_or("invalid context history artifact handle")?;
    let store = store.ok_or("context history artifact reader is unavailable")?;
    let (offset, max_bytes) = artifact_window_arguments(args)?;
    let record = store
        .load_json_artifact(user_id, session_id, id)
        .await
        .map_err(|e| e.to_string())?
        .ok_or("context history artifact was not found for this session")?;
    if record.user_id != user_id
        || record.session_id != session_id
        || record.artifact_id != id
        || record.artifact_kind != CONTEXT_HISTORY_ARTIFACT_KIND
        || record.status.as_deref() != Some("active")
    {
        return Err("context history artifact identity or status is invalid".into());
    }
    let history: ContextHistoryArtifactV1 = serde_json::from_value(record.content)
        .map_err(|e| format!("invalid context history artifact: {e}"))?;
    history.validate(session_id).map_err(str::to_owned)?;
    let page = history_window(handle, &history.transcript_json, args, offset, max_bytes)?;
    Ok(format!(
        "<context-history-artifact>\nArtifact: {handle}\nSource run: {}\nMessages: {}\n{page}\n</context-history-artifact>",
        history.source_run_id, history.message_count
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::explain_analyze_artifact::tests::MemoryStore;
    use serde_json::json;

    #[tokio::test]
    async fn stale_short_refs_cannot_bind_to_quoted_or_request_only_history() {
        use astra_turn_core::cloud::history_summary::history_summary_message;
        let old = format!(
            "{CONTEXT_HISTORY_ARTIFACT_URI_PREFIX}{}",
            uuid::Uuid::new_v4()
        );
        let current = format!(
            "{CONTEXT_HISTORY_ARTIFACT_URI_PREFIX}{}",
            uuid::Uuid::new_v4()
        );
        let history = vec![
            json!({"role":"user","content":old}),
            json!({"role":"tool","content":old}),
            history_summary_message(current.clone()),
        ];
        let mut view = history.clone();
        view.push(history_summary_message(old.clone()));
        project_history_refs(&mut view, &history);
        assert_eq!(view[0..2], history[0..2]);
        assert_eq!(view[2]["content"], short_ref(&current));
        assert_eq!(view[3]["content"], old);
        let mut args = json!({"artifact":short_ref(&old)});
        expand_history_ref(&mut args, &history);
        let error = resolve_request(None, "owner", "session", &args)
            .await
            .unwrap_err();
        assert!(error.contains("current summary"));
    }

    #[tokio::test]
    async fn incomplete_manifest_link_reports_a_copy_error_before_storage_access() {
        let link = |root: String| {
            format!(
                "{CONTEXT_HISTORY_ARTIFACT_URI_PREFIX}{CONTEXT_HISTORY_MANIFEST_ID_PREFIX}{root}"
            )
        };
        for invalid in [link("a".repeat(62)), link("A".repeat(64))] {
            let err =
                resolve_manifest_request(None, "user", "session", &json!({"artifact": invalid}))
                    .await
                    .unwrap_err();
            assert!(err.contains("Copy the complete artifact URI"));
        }
        assert_eq!(
            resolve_manifest_request(
                None,
                "user",
                "session",
                &json!({"artifact": link("a".repeat(64))})
            )
            .await
            .unwrap_err(),
            "Session history is unavailable"
        );
    }

    #[test]
    fn public_history_keeps_tool_evidence_without_internal_attribution_or_advisory_frames() {
        use crate::turn::wire_assembly::{
            RuntimeAuthorityKind, required_append_only_runtime_authority_message,
        };
        let frame = |kind, text: &str| {
            required_append_only_runtime_authority_message(
                text,
                kind,
                astra_turn_types::RuntimeAuthorityLifetime::CurrentUserTurn,
            )
            .unwrap()
            .unwrap()
        };
        let feedback = frame(
            RuntimeAuthorityKind::RuntimeFeedbackSnapshot,
            "old feedback",
        );
        let evidence = vec![
            json!({"role":"user","content":feedback["content"]}),
            frame(
                RuntimeAuthorityKind::ActiveWorkAttemptStart,
                "required control",
            ),
            json!({"role":"assistant","tool_calls":[{"id":"a","type":"function","function":{"name":"read_file","arguments":"{}"}}]}),
            json!({"role":"tool","tool_call_id":"a","content":"original result"}),
        ];
        let mut history = evidence.clone();
        astra_turn_core::tool_result_storage::mark_tool_result_run_id(
            history.last_mut().unwrap(),
            Some("run-history-1"),
        )
        .unwrap();
        history.splice(
            1..1,
            [
                feedback,
                frame(
                    RuntimeAuthorityKind::RuntimeContextSnapshot,
                    &"stale ".repeat(2000),
                ),
            ],
        );
        let (count, transcript) = project_public_history(&history).unwrap();
        assert_eq!(count, evidence.len());
        assert_eq!(transcript, serde_json::to_string(&evidence).unwrap());
        assert_eq!(
            astra_turn_core::tool_result_storage::tool_result_run_id(history.last().unwrap()),
            Some("run-history-1")
        );
        let page = history_window("current", &transcript, &json!({}), 0, 2048).unwrap();
        use astra_turn_core::safety_middleware::sanitize_tool_output_for_llm;
        assert_eq!(sanitize_tool_output_for_llm(&page).content, page);
        assert!(page.contains("original result"));
        let secret = "x".repeat(32);
        let sensitive = page.replace(
            "original result",
            &format!("Authorization: Bearer {secret}"),
        );
        let filtered = sanitize_tool_output_for_llm(&sensitive);
        assert!(filtered.credential_redactions > 0);
        assert!(!filtered.content.contains(&secret));
    }

    #[test]
    fn initial_history_read_keeps_the_receipt_without_loading_the_next_turn() {
        let transcript = json!([
            {"role":"user","content":"perform action"},
            {"role":"assistant","tool_calls":[{"id":"a"},{"id":"b"}]},
            {"role":"tool","tool_call_id":"a","content":"中文 },{ receipt A"},
            {"role":"tool","tool_call_id":"b","content":"receipt B"},
            {"role":"assistant","content":"done"},
            {"role":"user","content":"inspect logs"},
            {"role":"tool","content":"large log".repeat(920)}
        ])
        .to_string();
        let large_request = transcript
            .replace("large log", "")
            .replace("inspect logs", &"inspect logs".repeat(800));
        for (transcript, boundary) in [
            (&transcript, "End of this turn"),
            (&large_request, "The next message did not fit"),
        ] {
            let first = history_window(
                "current",
                transcript,
                &json!({"question":"where is the receipt?"}),
                0,
                8192,
            )
            .unwrap();
            assert!(first.contains(boundary));
            assert!(!first.contains("introspect("));
            assert!(first.contains("Use find with exact text"));
            let page = first
                .split_once("\n\n")
                .unwrap()
                .1
                .rsplit_once("\n\n")
                .unwrap()
                .0;
            assert!(
                page.contains("receipt A") && page.contains("receipt B") && page.contains("done")
            );
            assert!(!page.contains("inspect logs"));
            assert!(first.contains(&format!("offset={},", page.len())));
            let next =
                history_window("current", transcript, &json!({}), page.len(), 65536).unwrap();
            let tail = next
                .split_once("\n\n")
                .unwrap()
                .1
                .rsplit_once("\n\n")
                .unwrap()
                .0;
            assert_eq!(format!("{page}{tail}"), *transcript);
        }
        let hit = history_window(
            "current",
            &transcript,
            &json!({"find":"inspect logs"}),
            0,
            128,
        )
        .unwrap();
        assert!(hit.contains("inspect logs"));
    }

    #[test]
    fn earlier_link_and_forward_page_do_not_replay_the_same_history() {
        let older = format!(
            "{CONTEXT_HISTORY_ARTIFACT_URI_PREFIX}{}",
            uuid::Uuid::new_v4()
        );
        let earliest = format!(
            "{CONTEXT_HISTORY_ARTIFACT_URI_PREFIX}{CONTEXT_HISTORY_MANIFEST_ID_PREFIX}{}",
            "a".repeat(64)
        );
        let recent = format!("Recoverable history: {older}");
        let summary = format!(r"{recent}\nEarliest linked history: {earliest}");
        let tight = history_window("current", &summary, &json!({}), 0, summary.len() - 1).unwrap();
        assert!(tight.contains(&format!("offset={},", recent.len())));
        assert!(!tight.contains("Earliest linked history"));
        let transcript = format!("{summary} 新しいログ");
        let split = format!("{}{older} tail", "x".repeat(8190));
        let before = history_window("current", &split, &json!({}), 0, 8192).unwrap();
        assert!(before.contains("offset=8190,"));
        let error = history_window("current", &split, &json!({}), 8190, 8).unwrap_err();
        assert!(error.contains(&format!("at least {}", older.len())));
        let linked = history_window("current", &split, &json!({}), 8190, 8192).unwrap();
        assert!(linked.contains(&older));
        assert!(linked.contains("previous summary"));
        let first = history_window("current", &transcript, &json!({}), 0, 8192).unwrap();
        assert!(first.contains(&summary));
        assert!(first.contains("use Earliest linked history"));
        assert!(first.contains(&format!("offset={}", summary.len())));
        assert!(!first.contains("新しいログ"));
        let next = history_window("current", &transcript, &json!({}), summary.len(), 8192).unwrap();
        assert!(next.contains(" 新しいログ"));
        assert!(!next.contains(&older));
    }

    #[test]
    fn snapshot_index_uses_only_actual_calls_and_never_reports_a_partial_list() {
        let call =
            |name: &str| json!({"role":"assistant","tool_calls":[{"function":{"name":name}}]});
        let summary = json!({"role":"system","content":"previous bash output"});
        assert_eq!(
            snapshot_tools(&[summary, call("read_file"), call("read_file")]).as_deref(),
            Some("read_file")
        );
        assert_eq!(
            snapshot_tools(&[call("read_file"), call("bad\nname")]),
            None
        );
        assert_eq!(
            snapshot_tools(
                &(0..9)
                    .map(|i| call(&format!("tool{i}")))
                    .collect::<Vec<_>>()
            ),
            None
        );
    }

    #[test]
    fn history_search_keeps_the_matching_call_and_result_together_within_budget() {
        let mut messages = vec![
            json!({"role":"user","content":"check the status"}),
            json!({"role":"assistant","tool_calls":[{"id":"a","function":{"name":"lookup","arguments":"x".repeat(2400)}}]}),
            json!({"role":"tool","tool_call_id":"a","content":"original value: 一二三"}),
        ];
        let query = json!({"find":"check the status"});
        let only =
            history_window("history", &json!(messages).to_string(), &query, 0, 8192).unwrap();
        assert!(only.contains("original value: 一二三"));
        messages.push(json!({"role":"user","content":"next request"}));
        messages.push(json!({"role":"tool","content":"noise".repeat(3000)}));
        let transcript = json!(messages).to_string();
        let first = history_window("history", &transcript, &query, 0, 8192).unwrap();
        assert!(first.contains("original value: 一二三"));
        assert!(!first.contains("next request"));
        let later = history_window(
            "history",
            &transcript,
            &json!({"find":"next request"}),
            0,
            8192,
        )
        .unwrap();
        assert!(later.contains("next request"));
        let small = history_window(
            "history",
            &transcript,
            &json!({"find":"check the status","max_bytes":512}),
            0,
            512,
        )
        .unwrap();
        assert!(small.contains("offset=512, max_bytes=512"));
        assert!(!small.contains("original value"));
    }

    #[test]
    fn history_search_preserves_subject_without_crossing_the_cursor() {
        let text = "skip this. 东区 approved. 西区 pending review.";
        let offset = text.find("西区").unwrap();
        let page = history_window(
            "history",
            text,
            &json!({"find":"pending","max_bytes":48}),
            offset,
            48,
        )
        .unwrap();
        assert!(page.contains("西区 pending review."));
        assert!(!page.contains("approved"));
        assert!(page.contains(&format!("Bytes: [{offset}..")));
    }

    #[test]
    fn oversized_history_reads_resume_at_the_last_complete_character() {
        let text = format!("{}中receipt", "x".repeat(16 * 1024 - 1));
        let hit = history_window("history", &text, &json!({"find":"xx"}), 0, 8192).unwrap();
        assert!(hit.contains("offset=2048, max_bytes=2048"));
        let first = history_window("history", &text, &json!({}), 0, 65536).unwrap();
        assert!(first.contains("offset=16383, max_bytes=16384"));
        assert!(!first.contains("receipt"));
        let next = history_window("history", &text, &json!({}), 16383, 65536).unwrap();
        assert!(next.contains("中receipt"));
        assert!(next.contains("End of transcript."));
    }

    #[tokio::test]
    #[ignore = "requires isolated MatrixOne: ASTRA_TEST_DB_IT=1"]
    async fn database_history_roundtrip_preserves_exact_evidence_and_owner_scope() {
        assert_eq!(std::env::var("ASTRA_TEST_DB_IT").as_deref(), Ok("1"));
        let settings = astra_core::MatrixOneSettings::from_env();
        astra_services::storage::ensure_core_schema(&settings, "mysql")
            .await
            .unwrap();
        let pool = astra_core::SharedPool::new(&settings).await.unwrap();
        let owner = uuid::Uuid::new_v4().to_string();
        let session = uuid::Uuid::new_v4().to_string();
        sqlx::query("INSERT INTO agent_sessions (session_id,user_id,title,status,event_count) VALUES (?,?,'history recovery','active',0)")
            .bind(&session).bind(&owner).execute(pool.get()).await.unwrap();
        let writer = astra_services::DatabaseSessionArtifactStore::new(settings.clone())
            .with_pool(pool.clone());
        let transcript = serde_json::to_string(&json!([
            {"role":"assistant","tool_calls":[{"id":"receipt","type":"function","function":{"name":"read_file","arguments":"{}"}}]},
            {"role":"tool","tool_call_id":"receipt","content":format!("CONFIRMED_RECEIPT: {}", "中文 evidence\n".repeat(500))}
        ])).unwrap();
        let id = uuid::Uuid::new_v4().to_string();
        persist(
            &writer,
            &owner,
            &id,
            ContextHistoryArtifactV1::new(&session, "earlier-run", 2, transcript.clone()).unwrap(),
        )
        .await
        .unwrap();
        let reader_pool = astra_core::SharedPool::new(&settings).await.unwrap();
        let reader =
            astra_services::DatabaseSessionArtifactStore::new(settings).with_pool(reader_pool);
        let args = json!({"artifact":format!("{CONTEXT_HISTORY_ARTIFACT_URI_PREFIX}{id}"), "max_bytes":65_536});
        let output = resolve_request(Some(&reader), &owner, &session, &args)
            .await
            .unwrap();
        assert!(output.contains(&transcript));
        assert!(output.contains("Source run: earlier-run"));
        assert!(
            resolve_request(Some(&reader), "foreign-owner", &session, &args)
                .await
                .is_err()
        );
        assert!(
            resolve_request(Some(&reader), &owner, "foreign-session", &args)
                .await
                .is_err()
        );
        for statement in [
            "DELETE FROM session_artifact_references WHERE user_id=? AND session_id=?",
            "DELETE FROM session_artifacts WHERE user_id=? AND session_id=?",
            "DELETE FROM agent_sessions WHERE user_id=? AND session_id=?",
        ] {
            sqlx::query(statement)
                .bind(&owner)
                .bind(&session)
                .execute(pool.get())
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn stored_history_reads_exact_bytes_across_runs_and_rejects_foreign_or_corrupt_handles() {
        let store = MemoryStore::default();
        let id = uuid::Uuid::new_v4().to_string();
        let transcript =
            serde_json::to_string(&json!([{"role":"user","content":"中文 history"}])).unwrap();
        let history =
            ContextHistoryArtifactV1::new("session", "earlier-run", 1, transcript.clone()).unwrap();
        persist(&store, "owner", &id, history).await.unwrap();
        let args = json!({"artifact":format!("{CONTEXT_HISTORY_ARTIFACT_URI_PREFIX}{id}")});
        let output = resolve_request(Some(&store), "owner", "session", &args)
            .await
            .unwrap();
        assert!(output.contains(&transcript));
        assert!(output.contains("Source run: earlier-run"));
        let source = vec![
            astra_turn_core::cloud::history_summary::history_summary_message(format!(
                "Exact transcript: {}\n{}",
                args["artifact"].as_str().unwrap(),
                "previous preview ".repeat(1000),
            )),
            json!({"role":"user","content":"continue"}),
        ];
        let client = astra_turn_core::cloud_summary::test_support::MockSummaryClient::success(
            "### Primary Request\nContinue\n### Pending Tasks\nFinish\n### Current Work\nInspect\n### Current State\nIn progress",
        );
        let summary = astra_turn_core::cloud_summary::generate_compact_summary(&source, &client)
            .await
            .unwrap();
        let (candidate, _) = crate::turn::cloud::compaction::prepare_conversation_summary(
            &source,
            source.len(),
            astra_turn_core::cloud::history_summary::history_summary_message(summary),
            0,
            100_000,
            None,
            None,
        )
        .unwrap();
        assert!(candidate.tokens_freed() > 0);
        let restored = astra_turn_core::prompt_facing::sanitize_canonical_continuation_messages_with_turn_semantics(candidate.messages).unwrap();
        let handle = restored
            .iter()
            .filter_map(astra_turn_core::cloud::history_summary::history_summary_text)
            .flat_map(astra_turn_core::cloud::history_summary::context_history_artifact_handles)
            .next()
            .unwrap();
        let recovered = resolve_request(
            Some(&store),
            "owner",
            "session",
            &json!({"artifact":handle}),
        )
        .await
        .unwrap();
        assert!(
            recovered.contains(&transcript),
            "spill, semantic replacement and resume retain exact recovery"
        );
        for (owner, session) in [("another-owner", "session"), ("owner", "another-session")] {
            assert!(
                resolve_request(Some(&store), owner, session, &args)
                    .await
                    .is_err()
            );
        }
        let mut search = json!({"artifact":short_ref(handle),"find":"中文","max_bytes":6});
        expand_history_ref(&mut search, &restored);
        let hit = resolve_request(Some(&store), "owner", "session", &search)
            .await
            .unwrap();
        assert!(hit.contains("\n中文\n"));
        assert!(!hit.contains("中文 history"));
        assert!(
            resolve_request(Some(&store), "other", "session", &search)
                .await
                .is_err()
        );
        assert!(
            history_window(handle, &transcript, &json!({"find":"missing"}), 0, 64)
                .unwrap()
                .contains("No literal match")
        );
        let prefix = json!({"artifact":args["artifact"],"max_bytes":10});
        let output = resolve_request(Some(&store), "owner", "session", &prefix)
            .await
            .unwrap();
        assert!(output.contains("offset=10"));
        assert!(!output.contains(&transcript));
        let key = ("owner".into(), "session".into(), id);
        store
            .artifacts
            .lock()
            .unwrap()
            .get_mut(&key)
            .unwrap()
            .content["transcript_json"] = json!("[]");
        assert!(
            resolve_request(Some(&store), "owner", "session", &args)
                .await
                .unwrap_err()
                .contains("integrity")
        );
        assert!(
            resolve_request(None, "owner", "session", &args)
                .await
                .is_err()
        );
    }
}
