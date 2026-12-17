//! Small, owner-bound lists for context assembly. Parallel page reads share
//! one authorization decision and deadline, never a credential cache.
use super::{
    MemoriaToolGateway, PROFILE_INDEX_LIMIT, contains_sensitive_memory_content, list_page,
    valid_project,
};
use astra_memoria::MemoriaToolTransport;
use serde_json::{Value, json};
use std::time::Duration;
use tokio::time::{Instant, timeout_at};

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum IndexError {
    #[error("Astra could not verify memory access for this account and workspace.")]
    Access,
    #[error("The memory service is unavailable.")]
    Unavailable,
    #[error("The memory check timed out.")]
    Timeout,
    #[error("The memory service did not return a valid page for this scope.")]
    InvalidPage,
}

pub enum ContextIndex<'a> {
    Opening { project: Option<&'a str> },
    Session(&'a str),
}

#[derive(Debug, serde::Serialize)]
pub struct ContextNote {
    pub memory_id: String,
    pub memory_type: String,
    pub content: String,
    pub truncated: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    #[serde(skip)]
    pub profile_cursor: bool,
}

impl MemoriaToolGateway {
    /// Only a server composition port can authorize implicit reads. Disabled,
    /// unavailable and malformed results are distinct from a valid empty list.
    pub async fn context_index(
        &self,
        scope: ContextIndex<'_>,
        budget: Duration,
    ) -> Result<Vec<ContextNote>, IndexError> {
        let deadline = Instant::now() + budget;
        // Optional hints must leave the half-open probe to an explicit call.
        if match scope {
            ContextIndex::Opening { .. } => self.circuit.is_degraded(),
            ContextIndex::Session(_) => self.is_circuit_open(),
        } {
            return Err(IndexError::Unavailable);
        }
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
        let page = |query| async {
            timeout_at(deadline, read_page(&client, &endpoint, &transport, query))
                .await
                .unwrap_or(Err(IndexError::Timeout))
        };
        let mut notes = Vec::new();
        match scope {
            ContextIndex::Opening { project } => {
                let project =
                    project.filter(|name| valid_project(name) && !name.contains(['/', '\\']));
                let profiles = page(json!({"memory_type":"profile","limit":PROFILE_INDEX_LIMIT}));
                let scoped = async {
                    let name = project?;
                    page(json!({"subject_id":format!("project:{name}"),"limit":3}))
                        .await
                        .inspect_err(|reason| tracing::debug!(target: "astra::memory", ?reason, "skipped project hints"))
                        .ok()
                };
                let (profiles, scoped) = tokio::join!(profiles, scoped);
                if let Err(reason) = profiles {
                    if scoped.is_none() {
                        return Err(reason);
                    }
                    tracing::debug!(target: "astra::memory", ?reason, "skipped profile hints");
                }
                if let Ok((rows, next)) = profiles {
                    for row in rows.iter().filter(|row| row["subject_id"].is_null()) {
                        if let Some(mut note) = preview(row, super::MEMORY_COMPACT_VIEW_MAX_CHARS) {
                            note.profile_cursor = next.as_deref() == Some(&note.memory_id);
                            notes.push(note);
                        }
                    }
                }
                if let Some((rows, _)) = scoped {
                    notes.extend(
                        rows.iter()
                            .filter(|row| row["memory_type"] != "working")
                            .filter_map(|row| preview(row, super::MEMORY_COMPACT_VIEW_MAX_CHARS)),
                    );
                }
            }
            ContextIndex::Session(id) => {
                let (rows, _) =
                    page(json!({"session_id":id,"limit":8}))
                        .await
                        .inspect_err(|reason| match reason {
                            IndexError::Timeout | IndexError::Unavailable => {
                                self.record_service_failure()
                            }
                            IndexError::Access | IndexError::InvalidPage => {
                                self.record_service_success()
                            }
                        })?;
                notes.extend(
                    rows.iter()
                        .filter_map(|row| preview(row, super::MEMORY_OVERVIEW_VIEW_MAX_CHARS)),
                );
            }
        }
        self.record_service_success();
        Ok(notes)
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

fn preview(row: &Value, limit: usize) -> Option<ContextNote> {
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
    let end = content.char_indices().nth(limit);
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
        profile_cursor: false,
    })
}
