//! Small, owner-bound lists for context assembly. Parallel page reads share
//! one authorization decision and deadline, never a credential cache.
use super::{
    MEMORY_COMPACT_VIEW_MAX_CHARS, MEMORY_OVERVIEW_VIEW_MAX_CHARS, MemoriaToolGateway,
    MemoryCircuitBreaker, OpeningMemoryHealth, PROFILE_INDEX_LIMIT,
    contains_sensitive_memory_content, list_page,
};
use astra_memoria::MemoriaToolTransport;
use serde_json::{Value, json};
use std::time::Duration;
use tokio::time::{Instant, timeout_at};

const PROJECT_INDEX_LIMIT: usize = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum IndexError {
    #[error("Astra could not verify memory access for this account and workspace.")]
    Access,
    #[error("The memory service is unavailable.")]
    Unavailable,
    #[error("The memory service is busy. Please try again later.")]
    Throttled,
    #[error("The memory check timed out.")]
    Timeout,
    #[error("The memory service did not return a valid page for this scope.")]
    InvalidPage,
}

#[derive(Debug, serde::Serialize)]
pub struct ContextNote {
    pub memory_id: String,
    pub memory_type: String,
    pub content: String,
    pub truncated: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    /// The displayed name would address a different subject on this request.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub different_project_scope: bool,
    #[serde(skip)]
    pub profile_cursor: bool,
}

/// A failed optional page must not hide usable notes from the other page.
#[derive(Debug)]
pub struct OpeningIndex {
    pub notes: Vec<ContextNote>,
    pub partial: Option<(&'static str, IndexError)>,
}

impl MemoryCircuitBreaker {
    fn record_index_failure(&self, stage: &'static str, reason: IndexError) {
        let was_degraded = self.is_degraded();
        self.record_service_failure();
        if !was_degraded && self.is_degraded() {
            tracing::warn!(target: "astra::memory", stage, ?reason, "pausing memory index reads after repeated service failures");
        }
    }
}

impl MemoriaToolGateway {
    /// Both optional pages share one grant and deadline. During an outage
    /// skip even grant resolution if neither page can be read.
    pub async fn opening_index(
        &self,
        health: &OpeningMemoryHealth,
        budget: Duration,
    ) -> Result<OpeningIndex, IndexError> {
        let project = self.git_project.as_deref();
        if self.circuit.is_degraded()
            || (health.profile.cooling_down()
                && (project.is_none() || health.project.cooling_down()))
            || health.grants.is_open()
        {
            return Err(IndexError::Unavailable);
        }
        // The resolver returns account-specific denials and opaque errors.
        // Only a missed deadline establishes a shared availability signal.
        let reader = self.index_reader(budget).await;
        if matches!(reader, Err(IndexError::Timeout)) {
            health
                .grants
                .record_index_failure("authorization", IndexError::Timeout);
        } else {
            health.grants.record_service_success();
        }
        let reader = reader?;
        // Memoria cannot filter for an absent subject or exclude working
        // notes. Allow one window of ineligible rows without a second read.
        let profiles = reader.page(
            &health.profile,
            "profile",
            json!({"memory_type":"profile","limit":2 * PROFILE_INDEX_LIMIT}),
        );
        let scoped = async {
            let subject = project?;
            Some(
                reader
                    .page(
                        &health.project,
                        "project",
                        json!({"subject_id":subject,"limit":2 * PROJECT_INDEX_LIMIT}),
                    )
                    .await,
            )
        };
        let (profiles, scoped) = tokio::join!(profiles, scoped);
        let partial = match (&profiles, &scoped) {
            (Err(reason), Some(Ok(_))) => Some(("Preferences", *reason)),
            (Err(reason), _) => return Err(*reason),
            (_, Some(Err(reason))) => Some(("Project", *reason)),
            _ => None,
        };
        let mut notes = Vec::new();
        if let Ok((rows, next)) = profiles {
            let mut profiles =
                opening_previews(distinct_rows(&rows).filter(|row| row["subject_id"].is_null()));
            notes.extend(profiles.by_ref().take(PROFILE_INDEX_LIMIT));
            // Resume from the last displayed ID, never past an unseen note.
            if let Some(last) = notes.last_mut() {
                last.profile_cursor = (next.is_some() || profiles.next().is_some())
                    && astra_memoria::valid_list_cursor(&last.memory_id);
            }
        }
        if let Some(Ok((rows, _))) = scoped {
            notes.extend(
                opening_previews(
                    distinct_rows(&rows).filter(|row| row["memory_type"] != "working"),
                )
                .take(PROJECT_INDEX_LIMIT),
            );
        }
        fit_opening_notes(&mut notes);
        Ok(OpeningIndex { notes, partial })
    }

    /// Explicit organization uses the foreground circuit and always reports
    /// the difference between a valid empty list and a failed check.
    pub async fn session_index(
        &self,
        id: &str,
        budget: Duration,
    ) -> Result<Vec<ContextNote>, IndexError> {
        if self.circuit.cooling_down() {
            return Err(IndexError::Unavailable);
        }
        let reader = self.index_reader(budget).await?;
        let (rows, _) = reader
            .page(&self.circuit, "session", json!({"session_id":id,"limit":8}))
            .await?;
        Ok(distinct_rows(&rows)
            .filter_map(|row| {
                let mut note = preview(row)?;
                // A session can span checkouts. Compare before discarding the
                // raw subject; only the scope distinction belongs in the prompt.
                if let Some(name) = note.project.as_deref() {
                    note.different_project_scope = row["subject_id"]
                        != super::project_subject(name, self.git_project.as_deref());
                }
                Some(note)
            })
            .collect())
    }

    async fn index_reader(&self, budget: Duration) -> Result<IndexReader, IndexError> {
        let deadline = Instant::now() + budget;
        let port = self.memoria_port.as_ref().ok_or(IndexError::Unavailable)?;
        let transport = timeout_at(deadline, port.resolve_tool_transport(false))
            .await
            .map_err(|_| IndexError::Timeout)?
            .map_err(|_| IndexError::Access)?
            .ok_or(IndexError::Unavailable)?;
        let endpoint = format!("{}/v1/memories", transport.base_url.trim_end_matches('/'));
        let client = astra_core::net::client_builder_for_target(&endpoint)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|_| IndexError::Unavailable)?;
        Ok(IndexReader {
            client,
            endpoint,
            transport,
            deadline,
        })
    }
}

struct IndexReader {
    client: reqwest::Client,
    endpoint: String,
    transport: MemoriaToolTransport,
    deadline: Instant,
}

impl IndexReader {
    async fn page(
        &self,
        circuit: &MemoryCircuitBreaker,
        page: &'static str,
        query: Value,
    ) -> Result<(Vec<Value>, Option<String>), IndexError> {
        // Acquire the single probe only after successful grant resolution.
        if circuit.is_open() {
            return Err(IndexError::Unavailable);
        }
        let result = timeout_at(
            self.deadline,
            read_page(&self.client, &self.endpoint, &self.transport, query),
        )
        .await
        .unwrap_or(Err(IndexError::Timeout));
        match &result {
            Ok(_) => circuit.record_service_success(),
            Err(reason @ (IndexError::Timeout | IndexError::Unavailable)) => {
                circuit.record_index_failure(page, *reason);
            }
            // A single account's access, throttling or data cannot suppress
            // other accounts' openings or certify successful recovery.
            Err(reason) => {
                tracing::debug!(target: "astra::memory", page, ?reason, "skipped memory index page")
            }
        }
        result
    }
}

async fn read_page(
    client: &reqwest::Client,
    url: &str,
    transport: &MemoriaToolTransport,
    query: Value,
) -> Result<(Vec<Value>, Option<String>), IndexError> {
    let mut response = client
        .get(url)
        .header("Authorization", transport.authorization_header())
        .header("X-User-Id", &transport.owner_user_id)
        .query(&query)
        .send()
        .await
        .map_err(|_| IndexError::Unavailable)?;
    match response.status() {
        reqwest::StatusCode::OK => {}
        reqwest::StatusCode::FORBIDDEN | reqwest::StatusCode::UNAUTHORIZED => {
            return Err(IndexError::Access);
        }
        reqwest::StatusCode::TOO_MANY_REQUESTS => return Err(IndexError::Throttled),
        status if super::memory_status_counts_toward_circuit(status) => {
            return Err(IndexError::Unavailable);
        }
        _ => return Err(IndexError::InvalidPage),
    }
    // A corrupt or unbounded response must not consume arbitrary memory before
    // the row-count and content budgets can run.
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| IndexError::Unavailable)?
    {
        if body.len() + chunk.len() > 256 * 1024 {
            return Err(IndexError::InvalidPage);
        }
        body.extend_from_slice(&chunk);
    }
    let page = list_page(
        std::str::from_utf8(&body).map_err(|_| IndexError::InvalidPage)?,
        None,
        query["limit"].as_u64().ok_or(IndexError::InvalidPage)? as usize,
    )
    .ok_or(IndexError::InvalidPage)?;
    for row in &page.0 {
        if row["user_id"] != transport.owner_user_id
            || ["memory_type", "subject_id", "session_id"]
                .iter()
                .any(|&key| query.get(key).is_some_and(|expected| &row[key] != expected))
        {
            return Err(IndexError::InvalidPage);
        }
    }
    Ok(page)
}

/// Reserve a hint for every topic, then finish as many whole notes as possible.
/// Order only the allocation, never the notes: pagination follows backend order.
fn fit_opening_notes(notes: &mut [ContextNote]) {
    const COMPACT: usize = MEMORY_COMPACT_VIEW_MAX_CHARS;
    let mut spare = (PROFILE_INDEX_LIMIT + PROJECT_INDEX_LIMIT) * COMPACT;
    let mut tails = Vec::new();
    for note in notes {
        let mut chars = note.content.char_indices();
        let Some((cut, _)) = chars.nth(COMPACT) else {
            spare -= note.content.chars().count();
            continue;
        };
        spare -= COMPACT;
        tails.push((1 + chars.count(), cut, note));
    }
    // Stable ties favor earlier notes. Partial records cannot be completed.
    tails.sort_by_key(|(extra, _, _)| *extra);
    for (extra, cut, note) in tails {
        if !note.truncated && extra <= spare {
            spare -= extra;
        } else {
            note.content.truncate(cut);
            note.content.push('…');
            note.truncated = true;
        }
    }
}

// Validate the entire page first so conflicting copies cannot hide behind
// a duplicate ID. Preserve page order for both limits and cursor lookahead.
fn distinct_rows(rows: &[Value]) -> impl Iterator<Item = &Value> {
    let mut seen = std::collections::HashSet::with_capacity(rows.len());
    rows.iter()
        .filter_map(move |row| seen.insert(row["memory_id"].as_str()?).then_some(row))
}

/// Opening hints spend slots on distinct facts, not distinct storage IDs.
/// Compare only eligible rows and only within the current validated page.
/// Explicit organization must still see every ID it can inspect or correct.
fn opening_previews<'a>(
    rows: impl Iterator<Item = &'a Value>,
) -> impl Iterator<Item = ContextNote> {
    let mut seen = std::collections::HashSet::new();
    rows.filter_map(move |row| {
        let note = preview(row)?;
        super::complete_note_key(row)
            .is_none_or(|key| seen.insert(key))
            .then_some(note)
    })
}

fn preview(row: &Value) -> Option<ContextNote> {
    let id = row["memory_id"].as_str()?;
    let kind = row["memory_type"].as_str()?;
    let project = match &row["subject_id"] {
        Value::Null => None,
        _ => Some(super::memory_project(row)?.to_owned()),
    };
    let text = row["content"].as_str()?;
    if id.len() > 128
        || id.contains(['[', ']'])
        || id.chars().any(char::is_control)
        || contains_sensitive_memory_content(id)
        || !astra_prompts::memory_types::SUPPORTED_MEMORIA_TYPES.contains(&kind)
        || contains_sensitive_memory_content(text)
    {
        return None;
    }
    let mut content = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if contains_sensitive_memory_content(&content) {
        return None;
    }
    let end = content.char_indices().nth(MEMORY_OVERVIEW_VIEW_MAX_CHARS);
    if let Some((end, _)) = end {
        content.truncate(end);
        content.push('…');
    }
    Some(ContextNote {
        memory_id: id.to_owned(),
        memory_type: kind.to_owned(),
        truncated: end.is_some() || text != content || row["truncated"] == true,
        content,
        project,
        different_project_scope: false,
        profile_cursor: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn opening_previews_compare_full_notes_only_after_eligibility() {
        let prefix = "文".repeat(300);
        let rows = [
            json!({"memory_id":"bad[id]", "memory_type":"profile", "content":"Keep CASE"}),
            json!({"memory_id":"first", "memory_type":"profile", "content":"Keep CASE"}),
            json!({"memory_id":"copy", "memory_type":"profile", "content":" Keep CASE "}),
            json!({"memory_id":"case", "memory_type":"profile", "content":"Keep case"}),
            json!({"memory_id":"negated", "memory_type":"profile", "content":"Do not keep CASE"}),
            json!({"memory_id":"partial", "memory_type":"profile", "content":"Keep CASE", "truncated":true}),
            json!({"memory_id":"long-a", "memory_type":"profile", "content":format!("{prefix}A")}),
            json!({"memory_id":"long-b", "memory_type":"profile", "content":format!("{prefix}B")}),
        ];
        let notes = opening_previews(rows.iter()).collect::<Vec<_>>();
        assert_eq!(
            notes
                .iter()
                .map(|n| n.memory_id.as_str())
                .collect::<Vec<_>>(),
            ["first", "case", "negated", "partial", "long-a", "long-b"]
        );
        assert_eq!(notes[4].content, notes[5].content);
    }

    #[test]
    fn opening_budget_finishes_notes_without_crowding_out_other_topics() {
        let note = |size, partial| {
            preview(&json!({
                "memory_id": "m", "memory_type": "profile",
                "content": "文".repeat(size), "truncated": partial
            }))
            .unwrap()
        };
        // Even with space left, keep incomplete records as lookup hints.
        let mut sparse = [note(280, false), note(281, false), note(120, true)];
        fit_opening_notes(&mut sparse);
        assert_eq!(sparse[0].content, "文".repeat(280));
        assert!(!sparse[0].truncated);
        for clipped in &sparse[1..] {
            assert_eq!(clipped.content, format!("{}…", "文".repeat(96)));
            assert!(clipped.truncated);
        }

        // 84 spare characters can finish the first record alone, or both
        // smaller ones. Equal costs favor page order; do not move the cursor.
        let mut notes = [
            note(180, false),
            note(138, false),
            note(138, false),
            note(138, false),
            note(96, false),
            note(96, false),
            note(12, false),
            note(96, false),
        ];
        notes[3].profile_cursor = true;
        fit_opening_notes(&mut notes);
        assert_eq!(notes[0].content, format!("{}…", "文".repeat(96)));
        assert_eq!(notes[1].content, "文".repeat(138));
        assert_eq!(notes[2].content, "文".repeat(138));
        assert!(notes[0].truncated && notes[3].truncated);
        assert!(notes[3].profile_cursor);
        assert!(notes[4..].iter().all(|n| !n.truncated));
    }
}
