//! Small, owner-bound lists for context assembly. Parallel page reads share
//! one authorization decision and deadline, never a credential cache.
use super::{
    MEMORY_OVERVIEW_VIEW_MAX_CHARS, MemoriaToolGateway, MemoryCircuitBreaker, MemoryIndexRuntime,
    PROFILE_INDEX_LIMIT, contains_sensitive_memory_content, list_page, memoria_client,
};
use astra_memoria::{ContextIndex, ContextNote, MemoriaToolTransport, memoria_runtime_state};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::{Instant, timeout_at};

const PROJECT_INDEX_LIMIT: usize = 3;
const TOPIC_CHARS: usize = 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum IndexError {
    #[error("Astra could not verify memory access for this account and workspace.")]
    Access,
    #[error("The memory service is unavailable.")]
    Unavailable,
    #[error("The memory service is busy. Please try again later.")]
    Throttled,
    #[error("The memory check timed out during {0}.")]
    Timeout(&'static str),
    #[error("The memory service did not return a valid page for this scope.")]
    InvalidPage,
    #[error("This memory snapshot is no longer current.")]
    Changed,
}

/// A failed optional page must not hide usable notes from the other page.
#[derive(Debug)]
pub struct OpeningIndex {
    pub notes: Vec<ContextNote>,
    pub index: Arc<ContextIndex>,
    pub reused: bool,
    pub partial: Option<(&'static str, IndexError)>,
}

/// A single, fresh session page. A filtered or truncated page is useful for
/// comparison, but cannot establish that the whole session was reviewed.
#[derive(Debug)]
pub struct SessionIndex {
    pub repository: Option<String>,
    pub notes: Vec<ContextNote>,
    pub limited: bool,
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
        user_id: &str,
        session_id: &str,
        runtime: &MemoryIndexRuntime,
        budget: Duration,
    ) -> Result<OpeningIndex, IndexError> {
        let project = self.git_project.as_deref();
        if self.circuit.is_degraded()
            || (runtime.profile.cooling_down()
                && (project.is_none() || runtime.project.cooling_down()))
            || runtime.grants.is_open()
        {
            return Err(IndexError::Unavailable);
        }
        // The resolver returns account-specific denials and opaque errors.
        // Only a missed deadline establishes a shared availability signal.
        let deadline = Instant::now() + budget;
        let state = memoria_runtime_state();
        let lookup = state
            .begin_context_lookup(user_id, session_id)
            .ok_or(IndexError::Changed)?;
        let transport = self.index_transport(deadline).await;
        if let Err(reason @ IndexError::Timeout(_)) = &transport {
            runtime
                .grants
                .record_index_failure("authorization", *reason);
        } else {
            runtime.grants.record_service_success();
        }
        let transport = match transport {
            Ok(transport) => transport,
            Err(error) => {
                lookup.deny();
                return Err(error);
            }
        };
        // Never cache authority. A different account, binding, credential or
        // exact Git subject cannot revive an older session's excerpts.
        let mut key = Sha256::new();
        for field in [
            transport.base_url.as_str(),
            transport.owner_user_id.as_str(),
            transport.credential.as_str(),
            project.unwrap_or_default(),
        ] {
            key.update(field.len().to_be_bytes());
            key.update(field);
        }
        key.update([u8::from(transport.owner_scoped_master)]);
        let index = lookup
            .bind(key.finalize().into())
            .ok_or(IndexError::Changed)?;
        let reused =
            index.profiles.initialized() && (project.is_none() || index.projects.initialized());
        let partial = if reused {
            None
        } else {
            let reader = IndexReader::new(transport, deadline).await?;
            // Coalesce by page. An unavailable project service must not
            // force a healthy profile page to be read again, or vice versa.
            let profiles = reader.fill(&index.profiles, reader.profiles(runtime));
            let scoped = async {
                let subject = project?;
                Some(
                    reader
                        .fill(&index.projects, reader.project(runtime, subject))
                        .await,
                )
            };
            match tokio::join!(profiles, scoped) {
                (Err(IndexError::Access), _) | (_, Some(Err(IndexError::Access))) => {
                    state.discard_context_index(session_id, &index);
                    return Err(IndexError::Access);
                }
                (Err(reason), Some(Ok(_))) => Some(("Preferences", reason)),
                (Err(reason), _) => return Err(reason),
                (_, Some(Err(reason))) => Some(("Project", reason)),
                _ => None,
            }
        };
        if !index.is_current() {
            return Err(IndexError::Changed);
        }
        let mut notes = index
            .profiles
            .get()
            .into_iter()
            .chain(index.projects.get())
            .flatten()
            .cloned()
            .collect::<Vec<_>>();
        // Keep the detailed project notes ahead of the preference directory.
        notes.sort_by_key(|note| note.is_topic);
        Ok(OpeningIndex {
            notes,
            index,
            reused,
            partial,
        })
    }

    /// Explicit organization uses the foreground circuit and always reports
    /// the difference between a valid empty list and a failed check.
    pub async fn session_index(
        &self,
        id: &str,
        budget: Duration,
    ) -> Result<SessionIndex, IndexError> {
        if self.circuit.cooling_down() {
            return Err(IndexError::Unavailable);
        }
        let deadline = Instant::now() + budget;
        let reader = IndexReader::new(self.index_transport(deadline).await?, deadline).await?;
        let (rows, next) = reader
            .page(&self.circuit, "session", json!({"session_id":id,"limit":8}))
            .await?;
        let repository = self
            .git_project
            .as_deref()
            .and_then(super::git_project_name);
        let mut limited = next.is_some();
        let notes = distinct_rows(&rows)
            .filter_map(|row| {
                let note = preview(row);
                limited |= note.as_ref().is_none_or(|n| n.truncated);
                let mut note = note?;
                // A session can span checkouts. Compare before discarding the
                // raw subject; only the scope distinction belongs in the prompt.
                if let Some(subject) = row["subject_id"].as_str() {
                    if Some(subject) == self.git_project.as_deref() {
                        // Use the same selector as the tool and the duplicate check.
                        note.project = Some(".".to_owned());
                    } else {
                        note.different_project_scope = subject.starts_with("git:")
                            || note.project.as_deref().is_some_and(|name| {
                                super::project_selector(name, repository) == "."
                            });
                    }
                }
                Some(note)
            })
            .collect();
        Ok(SessionIndex {
            repository: repository.map(str::to_owned),
            notes,
            limited,
        })
    }

    async fn index_transport(&self, deadline: Instant) -> Result<MemoriaToolTransport, IndexError> {
        let port = self.memoria_port.as_ref().ok_or(IndexError::Unavailable)?;
        timeout_at(deadline, port.resolve_tool_transport(false))
            .await
            .map_err(|_| IndexError::Timeout("access verification"))?
            .map_err(|_| IndexError::Access)?
            .ok_or(IndexError::Unavailable)
    }
}

struct IndexReader {
    client: &'static reqwest::Client,
    endpoint: String,
    transport: MemoriaToolTransport,
    deadline: Instant,
}

impl IndexReader {
    async fn new(transport: MemoriaToolTransport, deadline: Instant) -> Result<Self, IndexError> {
        let endpoint = format!("{}/v1/memories", transport.base_url.trim_end_matches('/'));
        let client = timeout_at(deadline, memoria_client(&endpoint))
            .await
            .map_err(|_| IndexError::Timeout("client setup"))?
            .map_err(|_| IndexError::Unavailable)?;
        Ok(Self {
            client,
            endpoint,
            transport,
            deadline,
        })
    }

    // A concurrent initializer may have started with a later deadline.
    // Waiting on its result must stay inside this caller's own budget.
    async fn fill(
        &self,
        cell: &tokio::sync::OnceCell<Vec<ContextNote>>,
        load: impl Future<Output = Result<Vec<ContextNote>, IndexError>>,
    ) -> Result<(), IndexError> {
        timeout_at(self.deadline, cell.get_or_try_init(|| load))
            .await
            .map_err(|_| IndexError::Timeout("a shared index read"))??;
        Ok(())
    }

    // Memoria cannot filter for an absent subject or exclude working notes.
    // Allow one window of ineligible rows without a second request.
    async fn profiles(&self, runtime: &MemoryIndexRuntime) -> Result<Vec<ContextNote>, IndexError> {
        let (rows, next) = self
            .page(
                &runtime.profile,
                "profile",
                json!({"memory_type":"profile","limit":2 * PROFILE_INDEX_LIMIT}),
            )
            .await?;
        Ok(opening_previews(
            distinct_rows(&rows).filter(|row| row["subject_id"].is_null()),
            PROFILE_INDEX_LIMIT,
            next.is_some(),
        ))
    }

    async fn project(
        &self,
        runtime: &MemoryIndexRuntime,
        subject: &str,
    ) -> Result<Vec<ContextNote>, IndexError> {
        let (rows, _) = self
            .page(
                &runtime.project,
                "project",
                json!({"subject_id":subject,"limit":2 * PROJECT_INDEX_LIMIT}),
            )
            .await?;
        Ok(opening_previews(
            distinct_rows(&rows).filter(|row| row["memory_type"] != "working"),
            PROJECT_INDEX_LIMIT,
            false,
        ))
    }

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
            read_page(self.client, &self.endpoint, &self.transport, query),
        )
        .await
        .unwrap_or(Err(IndexError::Timeout(page)));
        match &result {
            Ok(_) => circuit.record_service_success(),
            Err(reason @ (IndexError::Timeout(_) | IndexError::Unavailable)) => {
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
    let request = client
        .get(url)
        .header("Authorization", transport.authorization_header())
        .header("X-User-Id", &transport.owner_user_id)
        .query(&query);
    let mut response = transport
        .send(request)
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
    primary_limit: usize,
    more_profiles: bool,
) -> Vec<ContextNote> {
    let mut seen = std::collections::HashSet::new();
    let mut candidates = rows
        .filter_map(|row| {
            let note = preview(row)?;
            if super::complete_note_key(row).is_some_and(|key| !seen.insert(key)) {
                return None;
            }
            let meta = &row["extra_metadata"];
            let importance = meta["importance"]
                .as_f64()
                .filter(|v| (0.0..=1.0).contains(v))
                .unwrap_or(0.5);
            // Only an explicit topic groups records. Never infer scope from
            // words in the body or send untrusted metadata to the model.
            let topic = meta["tags"][0]
                .as_str()
                .map(str::trim)
                .filter(|tag| !tag.is_empty() && tag.len() <= 128);
            Some((note, importance, topic))
        })
        .collect::<Vec<_>>();
    // Bind the cursor before prioritizing, never to the last rendered ID.
    if more_profiles && let Some((last, _, _)) = candidates.last_mut() {
        last.profile_cursor = astra_memoria::valid_list_cursor(&last.memory_id);
    }
    if candidates.len() > primary_limit {
        // The strongest record represents its topic, even if it was last
        // on the page. Only repeated tags lose a tie with another topic.
        candidates.sort_by(|a, b| b.1.total_cmp(&a.1));
        let mut topics = std::collections::HashSet::new();
        for group in candidates.chunk_by_mut(|a, b| a.1 == b.1) {
            for (_, _, tag) in group.iter_mut() {
                *tag = tag.filter(|t| !topics.insert(*t));
            }
            group.sort_by_key(|(_, _, repeated)| repeated.is_some());
        }
    }
    candidates
        .into_iter()
        .enumerate()
        .map(|(i, (mut note, _, _))| {
            if i >= primary_limit {
                note.is_topic = true;
                if let Some((cut, _)) = note.content.char_indices().nth(TOPIC_CHARS) {
                    note.content.truncate(cut);
                    note.content.push('…');
                    note.content.shrink_to_fit();
                    note.truncated = true;
                }
            }
            note
        })
        .collect()
}

/// The opening index presents each saved note on one line before budgeting it.
pub fn memory_index_text(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn preview(row: &Value) -> Option<ContextNote> {
    let id = row["memory_id"].as_str()?;
    let kind = row["memory_type"].as_str()?;
    let project = match &row["subject_id"] {
        Value::Null => None,
        _ => Some(super::memory_project(row)?.to_owned()),
    };
    let text = row["content"].as_str()?;
    if !super::safe_memory_context_id(id)
        || !astra_prompts::memory_types::SUPPORTED_MEMORIA_TYPES.contains(&kind)
        || contains_sensitive_memory_content(text)
    {
        return None;
    }
    let mut content = memory_index_text(text);
    if contains_sensitive_memory_content(&content) {
        return None;
    }
    let end = content.char_indices().nth(MEMORY_OVERVIEW_VIEW_MAX_CHARS);
    if let Some((end, _)) = end {
        content.truncate(end);
        content.push('…');
        // A truncated String still owns the full upstream allocation. Keep
        // the retained size bounded even for a page with a single huge row.
        content.shrink_to_fit();
    }
    Some(ContextNote {
        memory_id: id.to_owned(),
        memory_type: kind.to_owned(),
        truncated: end.is_some() || text != content || row["truncated"] == true,
        content,
        project,
        different_project_scope: false,
        is_topic: false,
        profile_cursor: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_shorter_deadline_does_not_cancel_the_shared_page() {
        use futures::FutureExt;
        let cell = tokio::sync::OnceCell::new();
        let mut initializer = std::pin::pin!(cell.get_or_init(|| async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            Vec::new()
        }));
        assert!(initializer.as_mut().now_or_never().is_none());
        let reader = IndexReader::new(
            MemoriaToolTransport {
                base_url: "http://localhost".into(),
                credential: "test".into(),
                owner_user_id: "user".into(),
                owner_scoped_master: false,
                inline: None,
            },
            Instant::now() + Duration::from_millis(10),
        )
        .await
        .unwrap();
        assert_eq!(
            reader.fill(&cell, async { panic!("duplicate read") }).await,
            Err(IndexError::Timeout("a shared index read"))
        );
        assert!(!cell.initialized());
        assert!(initializer.await.is_empty());
        assert!(cell.initialized());
    }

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
        let notes = opening_previews(rows.iter(), PROFILE_INDEX_LIMIT, false);
        assert_eq!(
            notes
                .iter()
                .map(|n| n.memory_id.as_str())
                .collect::<Vec<_>>(),
            ["first", "case", "negated", "partial", "long-a", "long-b"]
        );
        assert!(!notes[4].is_topic && notes[5].is_topic);
        assert_eq!(notes[5].content, format!("{}…", "文".repeat(TOPIC_CHARS)));
    }

    #[test]
    fn directory_prioritizes_distinct_topics_without_losing_the_backend_cursor() {
        let mut rows = (0..10)
            .map(|i| {
                json!({
                    "memory_id": format!("{:032x}", 100-i),
                    "memory_type": "profile",
                    "content": format!("Topic {i} {}", "中".repeat(170)),
                    "extra_metadata":{"tags":["shared"]}
                })
            })
            .collect::<Vec<_>>();
        rows[2]["extra_metadata"] = json!({"tags":[42], "importance":2});
        rows[4]["extra_metadata"]["importance"] = json!(0.8);
        rows[6]["extra_metadata"] = json!({"tags":["another"], "importance":0.7});
        rows[8]["extra_metadata"]["tags"] = json!(["distinct"]);
        rows[9]["extra_metadata"]["importance"] = json!(1.0);
        let notes = opening_previews(rows.iter(), PROFILE_INDEX_LIMIT, true);
        assert_eq!(notes.len(), 10);
        assert_eq!(notes.iter().filter(|n| n.profile_cursor).count(), 1);
        assert!(notes[0].profile_cursor);
        assert_eq!(notes[0].memory_id, rows[9]["memory_id"]);
        assert_eq!(notes[1].memory_id, rows[4]["memory_id"]);
        assert_eq!(notes[2].memory_id, rows[6]["memory_id"]);
        assert_eq!(notes[3].memory_id, rows[2]["memory_id"]);
        assert_eq!(notes[4].memory_id, rows[8]["memory_id"]);
        assert_eq!(notes[5].memory_id, rows[0]["memory_id"]);
        assert!(notes.iter().skip(5).all(|n| n.is_topic && n.truncated));
        for note in &notes[..PROFILE_INDEX_LIMIT] {
            assert!(!note.truncated);
            assert_eq!(note.content.chars().count(), 178);
        }
    }

    #[test]
    fn source_preview_bounds_large_records_without_a_second_page_budget() {
        for size in [280, 281, 4096] {
            let note = preview(&json!({
                "memory_id":"m", "memory_type":"profile", "content":"文".repeat(size)
            }))
            .unwrap();
            assert_eq!(note.truncated, size > 280);
            assert_eq!(note.content.trim_end_matches('…'), "文".repeat(280));
        }
    }
}
