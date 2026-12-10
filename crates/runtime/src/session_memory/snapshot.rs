//! Reading previously stored, session-scoped memory snapshots.

use crate::turn::cloud::memoria_compact::MemoriaMemory;
use astra_prompts::memory_proto::{MemoryEntry, NS_SESSION, ST_ACTIVE};
use astra_turn_types::session_facts::SessionFacts;
use serde::{Deserialize, Serialize};

pub const SESSION_MEMORY_PREFIX: &str = "[@session/active]";
pub const SESSION_MEMORY_MEMORIA_TYPE: &str = "working";
const SESSION_MEMORY_SCHEMA_VERSION: u16 = 2;

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct SessionNarrative {
    #[serde(default)]
    pub session_title: String,
    #[serde(default)]
    pub task_spec: String,
    #[serde(default)]
    pub current_state: Vec<String>,
    #[serde(default)]
    pub active_goals: Vec<String>,
    #[serde(default)]
    pub pending_todos: Vec<String>,
    #[serde(default)]
    pub corrections: Vec<String>,
    #[serde(default)]
    pub learnings: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SessionMemorySnapshot {
    pub schema_version: u16,
    pub session_id: String,
    pub updated_turn: u32,
    #[serde(default)]
    pub facts: SessionFacts,
    pub narrative: SessionNarrative,
}

impl SessionMemorySnapshot {
    fn overview_without_facts(&self) -> String {
        let mut sections = Vec::new();
        if !self.narrative.task_spec.is_empty() {
            sections.push(format!(
                "Task specification: {}",
                single_line(&self.narrative.task_spec)
            ));
        }
        push_capped_section(
            &mut sections,
            "Current state",
            &self.narrative.current_state,
            3,
        );
        push_capped_section(
            &mut sections,
            "Open loops",
            &self.narrative.pending_todos,
            4,
        );
        push_capped_section(&mut sections, "Corrections", &self.narrative.corrections, 4);
        push_capped_section(&mut sections, "Learnings", &self.narrative.learnings, 3);
        sections.join("\n")
    }

    pub fn to_markdown(&self) -> String {
        let files_from_facts = self
            .facts
            .active_files
            .iter()
            .rev()
            .take(10)
            .map(|f| format!("{} {} (t{})", f.last_action, f.path, f.turn))
            .collect::<Vec<_>>();
        let corrections = if let Some(last_error) = &self.facts.error_state.last_error {
            let mut out = self.narrative.corrections.clone();
            if !out.iter().any(|line| line.contains(last_error)) {
                out.push(format!(
                    "System observed {} errors; latest: {}",
                    self.facts.error_state.total_errors, last_error
                ));
            }
            out
        } else {
            self.narrative.corrections.clone()
        };
        let mut sections = vec!["# Session Memory".to_string()];
        push_scalar_markdown_section(
            &mut sections,
            "Session Title",
            &self.narrative.session_title,
        );
        push_list_markdown_section(&mut sections, "Active Goals", &self.narrative.active_goals);
        push_list_markdown_section(
            &mut sections,
            "Pending Todos",
            &self.narrative.pending_todos,
        );
        push_list_markdown_section(
            &mut sections,
            "Current State",
            &self.narrative.current_state,
        );
        push_scalar_markdown_section(
            &mut sections,
            "Task Specification",
            &self.narrative.task_spec,
        );
        push_list_markdown_section(&mut sections, "Files and Functions", &files_from_facts);
        push_list_markdown_section(&mut sections, "Errors & Corrections", &corrections);
        push_list_markdown_section(&mut sections, "Learnings", &self.narrative.learnings);
        sections.join("\n\n")
    }
}

pub fn decode_session_memory_entry(raw: &str, session_id: &str) -> Option<String> {
    decode_session_memory_snapshot(raw, session_id).map(|snapshot| snapshot.to_markdown())
}

pub fn select_latest_session_memory_snapshot<'a>(
    memories: &'a [MemoriaMemory],
    session_id: &str,
) -> Result<Option<(&'a MemoriaMemory, SessionMemorySnapshot)>, String> {
    let mut latest_active: Option<(&MemoriaMemory, SessionMemorySnapshot)> = None;
    let mut ambiguous = false;
    for memory in memories {
        if memory.memory_type != SESSION_MEMORY_MEMORIA_TYPE
            || memory.session_id.as_deref() != Some(session_id)
            || astra_memoria::validate_memory_id(&memory.memory_id).is_err()
        {
            continue;
        }
        if let Some(snapshot) = decode_session_memory_snapshot(&memory.content, session_id) {
            match &latest_active {
                Some((best, previous)) if snapshot.updated_turn == previous.updated_turn => {
                    // An opaque ID cannot order different snapshots from the
                    // same turn. Only identical entries can be tied safely.
                    ambiguous |= memory.content != best.content;
                }
                Some((_, previous)) if snapshot.updated_turn < previous.updated_turn => {}
                _ => {
                    latest_active = Some((memory, snapshot));
                    ambiguous = false;
                }
            }
        }
    }
    if ambiguous {
        return Err(
            "multiple session snapshots have the same latest turn; their order is unknown".into(),
        );
    }
    Ok(latest_active)
}

pub fn decode_session_memory_prompt(
    raw: &str,
    session_id: &str,
    facts_override: Option<&SessionFacts>,
    include_overview: bool,
) -> Option<String> {
    let snapshot = decode_session_memory_snapshot(raw, session_id)?;
    let entry = MemoryEntry::parse(raw.trim())?;
    let facts = facts_override.unwrap_or(&snapshot.facts);
    let mut parts = vec![format!(
        "## Session State\nSnapshot provenance: updated through session turn {}.\nLatest state: {}",
        snapshot.updated_turn,
        entry.compact_view(),
    )];
    let facts_text = facts.to_injection();
    if !facts_text.trim().is_empty() {
        parts.push(facts_text.trim().to_string());
    }
    if include_overview {
        let overview = snapshot.overview_without_facts();
        if !overview.is_empty() {
            parts.push(overview);
        }
    }
    Some(parts.join("\n"))
}

pub(crate) fn decode_session_memory_snapshot(
    raw: &str,
    session_id: &str,
) -> Option<SessionMemorySnapshot> {
    let entry = MemoryEntry::parse(raw.trim())?;
    if entry.ns != NS_SESSION || entry.status != ST_ACTIVE {
        return None;
    }
    let detail = entry.detail_layer()?;
    let snapshot: SessionMemorySnapshot = serde_json::from_str(detail).ok()?;
    (snapshot.schema_version == SESSION_MEMORY_SCHEMA_VERSION && snapshot.session_id == session_id)
        .then_some(snapshot)
}

fn push_capped_section(out: &mut Vec<String>, label: &str, items: &[String], cap: usize) {
    if items.is_empty() {
        return;
    }
    let rendered = items
        .iter()
        .take(cap)
        .map(|item| single_line(item))
        .collect::<Vec<_>>()
        .join("; ");
    let suffix = if items.len() > cap {
        format!(" (+{} more)", items.len() - cap)
    } else {
        String::new()
    };
    out.push(format!("{label}: {rendered}{suffix}"));
}

fn push_scalar_markdown_section(out: &mut Vec<String>, name: &str, value: &str) {
    let value = value.trim();
    if !value.is_empty() {
        out.push(format!("## {name}\n{value}"));
    }
}

fn push_list_markdown_section(out: &mut Vec<String>, name: &str, items: &[String]) {
    if items.is_empty() {
        return;
    }
    let body = items
        .iter()
        .map(|item| format!("- {}", item.trim()))
        .collect::<Vec<_>>()
        .join("\n");
    out.push(format!("## {name}\n{body}"));
}

fn single_line(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[cfg(test)]
fn fixture_snapshot(session_id: &str, markdown: &str) -> SessionMemorySnapshot {
    let mut narrative = SessionNarrative::default();
    let mut section = "";
    for line in markdown.lines() {
        let line = line.trim();
        if let Some(heading) = line.strip_prefix("## ") {
            section = heading;
            continue;
        }
        let value = line.strip_prefix("- ").unwrap_or(line).trim();
        if value.is_empty() {
            continue;
        }
        match section {
            "Session Title" => narrative.session_title = value.to_owned(),
            "Task Specification" => narrative.task_spec = value.to_owned(),
            "Current State" => narrative.current_state.push(value.to_owned()),
            "Active Goals" => narrative.active_goals.push(value.to_owned()),
            "Pending Todos" => narrative.pending_todos.push(value.to_owned()),
            "Errors & Corrections" => narrative.corrections.push(value.to_owned()),
            "Learnings" => narrative.learnings.push(value.to_owned()),
            _ => {}
        }
    }
    SessionMemorySnapshot {
        schema_version: 2,
        session_id: session_id.to_owned(),
        updated_turn: 0,
        facts: SessionFacts::default(),
        narrative,
    }
}

#[cfg(test)]
pub(crate) fn fixture_session_memory_entry(session_id: &str, markdown: &str) -> String {
    let snapshot = fixture_snapshot(session_id, markdown);
    let label = snapshot
        .narrative
        .current_state
        .first()
        .or(snapshot.narrative.active_goals.first())
        .map(String::as_str)
        .unwrap_or("Session memory");
    let detail = serde_json::to_string(&snapshot).unwrap();
    MemoryEntry::new_layered(NS_SESSION, ST_ACTIVE, label, None, Some(&detail)).encode()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn historical_snapshot_is_bound_to_its_session() {
        let encoded =
            fixture_session_memory_entry("session-a", "## Current State\n- Continue the task");
        assert!(
            decode_session_memory_entry(&encoded, "session-a")
                .unwrap()
                .contains("Continue the task")
        );
        assert!(decode_session_memory_entry(&encoded, "session-b").is_none());
    }

    #[test]
    fn latest_snapshot_is_selected_by_turn_not_retrieval_order() {
        let make = |id: &str, turn: u32| {
            let mut snapshot = fixture_snapshot("session-a", "## Current State\n- Work");
            snapshot.updated_turn = turn;
            let detail = serde_json::to_string(&snapshot).unwrap();
            MemoriaMemory {
                memory_id: id.into(),
                content: MemoryEntry::new_layered(
                    NS_SESSION,
                    ST_ACTIVE,
                    "Work",
                    None,
                    Some(&detail),
                )
                .encode(),
                memory_type: "working".into(),
                session_id: Some("session-a".into()),
                ..Default::default()
            }
        };
        let records = [make("old", 1), make("latest", 7), make("other", 3)];
        let (memory, snapshot) = select_latest_session_memory_snapshot(&records, "session-a")
            .unwrap()
            .unwrap();
        assert_eq!(memory.memory_id, "latest");
        assert_eq!(snapshot.updated_turn, 7);
    }

    #[test]
    fn differing_snapshots_at_the_latest_turn_have_no_trustworthy_order() {
        let make = |id: &str, turn: u32, state: &str| {
            let mut snapshot = fixture_snapshot("session-a", "");
            snapshot.updated_turn = turn;
            snapshot.narrative.current_state.push(state.into());
            let detail = serde_json::to_string(&snapshot).unwrap();
            MemoriaMemory {
                memory_id: id.into(),
                content: MemoryEntry::new_layered(
                    NS_SESSION,
                    ST_ACTIVE,
                    state,
                    None,
                    Some(&detail),
                )
                .encode(),
                memory_type: "working".into(),
                session_id: Some("session-a".into()),
                ..Default::default()
            }
        };
        let older = make("z-older", 5, "Older state");
        let newer = make("a-newer", 5, "Corrected state");
        assert!(
            select_latest_session_memory_snapshot(&[older.clone(), newer.clone()], "session-a")
                .is_err()
        );
        assert!(
            select_latest_session_memory_snapshot(&[newer.clone(), older.clone()], "session-a")
                .is_err()
        );
        let latest = make("latest", 6, "Later turn");
        let rows = [older, newer, latest];
        let (_, snapshot) = select_latest_session_memory_snapshot(&rows, "session-a")
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.updated_turn, 6);
    }
}
