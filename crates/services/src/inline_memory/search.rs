//! Keyword recall with SQL `LIKE`, and the maintenance views built on it.
//!
//! Every statement reads one owner's rows only, so neither results nor
//! relevance weights depend on what other owners stored.

use std::collections::{HashMap, HashSet};

use chrono::NaiveDateTime;
use serde_json::{Value, json};
use sqlx::{MySql, QueryBuilder, Row, query};

use super::schema::RECORD_COLUMNS;
use super::store::{Record, Writer, active_branch, now, push_list, push_live};
use super::{Failure, Outcome, Params, SqlMemory, memory_type};

const MAX_QUERY_BYTES: usize = 32 * 1024;
/// Longer queries keep their longest, usually most specific, terms.
const MAX_TERMS: usize = 24;
/// Notes this decayed are no longer recalled.
const MIN_CONFIDENCE: f64 = 0.05;
const RECENCY_HOURS: f64 = 168.0;
const FEEDBACK_WEIGHT: f64 = 0.1;
const REFLECT_NOTES: i64 = 50;
/// Share of common terms at which two notes are considered related.
const RELATED_NOTES: f64 = 0.3;
/// Share at which two current notes probably state the same fact twice.
const OVERLAPPING_NOTES: f64 = 0.6;
const CONSOLIDATE_COOLDOWN_SECS: i64 = 1800;

struct Recall<'a> {
    query: &'a str,
    limit: usize,
    session: Option<&'a str>,
    session_only: bool,
    subject: Option<&'a str>,
    types: Vec<&'static str>,
}

/// Split text into lowercase search terms. Terms contain only letters and
/// digits, so none can act as a `LIKE` wildcard. Scripts written without
/// spaces are split into overlapping pairs of characters.
fn terms(text: &str) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut terms = Vec::new();
    let mut add = |term: String| {
        if seen.insert(term.clone()) {
            terms.push(term);
        }
    };
    for word in text
        .to_lowercase()
        .split(|c: char| !c.is_alphanumeric())
        .filter(|word| !word.is_empty())
    {
        let chars: Vec<char> = word.chars().collect();
        for run in chars.chunk_by(|a, b| unspaced(*a) == unspaced(*b)) {
            if unspaced(run[0]) && run.len() > 2 {
                run.windows(2).for_each(|pair| add(pair.iter().collect()));
            } else if run.len() > 1 || unspaced(run[0]) || chars.len() == 1 {
                add(run.iter().collect());
            }
        }
    }
    terms
}

/// Han, kana, Thai, Lao, Khmer and Myanmar are written without word spaces.
fn unspaced(c: char) -> bool {
    matches!(u32::from(c),
        0x0E00..=0x0EFF | 0x1000..=0x109F | 0x1780..=0x17FF | 0x3040..=0x30FF
        | 0x3400..=0x4DBF | 0x4E00..=0x9FFF | 0xF900..=0xFAFF | 0x20000..=0x323AF)
}

fn query_terms(text: &str) -> Vec<String> {
    let mut terms = terms(text);
    if terms.len() > MAX_TERMS {
        terms.sort_by_key(|term| std::cmp::Reverse(term.chars().count()));
        terms.truncate(MAX_TERMS);
    }
    terms
}

/// Rare terms identify a note better than terms most notes contain.
fn rarity(total: i64, matches: i64) -> f64 {
    (1.0 + (total - matches) as f64 / (matches as f64 + 0.5)).ln() + 0.01
}

/// Memoria's weights, with its vector share given to the keyword score.
fn score(
    keyword: f64,
    record: &Record,
    feedback: f64,
    same_session: bool,
    now: NaiveDateTime,
) -> Option<f64> {
    let age_hours = (now - record.observed_at).num_seconds().max(0) as f64 / 3600.0;
    let confidence =
        record.initial_confidence * (-age_hours / 24.0 / record.trust_tier.half_life_days).exp();
    if confidence < MIN_CONFIDENCE {
        return None;
    }
    let base = 0.5 * keyword
        + 0.2 * (-age_hours / RECENCY_HOURS).exp()
        + 0.3 * confidence
        + if same_session { 0.1 } else { 0.0 };
    Some(base * (1.0 + FEEDBACK_WEIGHT * feedback).clamp(0.5, 2.0))
}

impl Recall<'_> {
    fn push_scope(&self, sql: &mut QueryBuilder<MySql>, owner: &str, branch: &str) {
        push_live(sql, owner, branch);
        if let Some(session) = self.session.filter(|_| self.session_only) {
            sql.push(" AND session_id = ").push_bind(session.to_owned());
        }
        if let Some(subject) = self.subject {
            sql.push(" AND subject_id = ").push_bind(subject.to_owned());
        }
        if !self.types.is_empty() {
            push_list(sql, "memory_type", self.types.iter().copied());
        }
    }
}

impl SqlMemory {
    pub(super) async fn recall(
        &self,
        owner: &str,
        params: Params<'_>,
        default_limit: i64,
    ) -> Outcome<Value> {
        params.reject_branch()?;
        let session = params.scope("session_id")?;
        let session_only = match params.text("session_scope")? {
            None | Some("prefer") => false,
            Some("only") if session.is_some() => true,
            Some("only") => {
                return Err(Failure::invalid("session_scope 'only' requires session_id"));
            }
            Some(_) => return Err(Failure::invalid("session_scope must be 'prefer' or 'only'")),
        };
        let found = self
            .search(
                owner,
                Recall {
                    query: params.required("query")?,
                    limit: params.integer("top_k", default_limit)?.clamp(1, 100) as usize,
                    session,
                    session_only,
                    subject: params.scope("subject_id")?,
                    types: params
                        .strings("memory_types")?
                        .into_iter()
                        .map(memory_type)
                        .collect::<Outcome<_>>()?,
                },
            )
            .await?;
        let results: Vec<_> = found
            .iter()
            .map(|(record, score)| record.to_json(owner, Some(*score)))
            .collect();
        Ok(match &params.0["explain"] {
            Value::Null | Value::Bool(false) => json!(results),
            Value::String(level) if matches!(level.as_str(), "none" | "false") => json!(results),
            _ => json!({
                "explain": {"path": "keyword", "result_count": results.len()},
                "results": results,
            }),
        })
    }

    pub(super) async fn best_match(&self, owner: &str, query: &str) -> Outcome<Option<String>> {
        let recall = Recall {
            query,
            limit: 1,
            session: None,
            session_only: false,
            subject: None,
            types: Vec::new(),
        };
        let found = self.search(owner, recall).await?;
        Ok(found.into_iter().next().map(|(record, _)| record.memory_id))
    }

    async fn search(&self, owner: &str, recall: Recall<'_>) -> Outcome<Vec<(Record, f64)>> {
        if recall.query.len() > MAX_QUERY_BYTES {
            return Err(Failure::invalid("query exceeds 32 KiB limit"));
        }
        let terms = query_terms(recall.query);
        if terms.is_empty() {
            return Ok(Vec::new());
        }
        let mut connection = self.read_connection().await?;
        let db = connection.connection_mut();
        let branch = active_branch(db, owner).await?;

        // Count how common each term is among the notes in scope.
        let mut counts = QueryBuilder::<MySql>::new("SELECT COUNT(*) AS total");
        for (index, term) in terms.iter().enumerate() {
            counts
                .push(", COUNT(CASE WHEN text LIKE ")
                .push_bind(format!("%{term}%"))
                .push(format!(" THEN 1 END) AS t{index}"));
        }
        counts.push(" FROM (SELECT LOWER(content) AS text FROM inline_memory_records WHERE");
        recall.push_scope(&mut counts, owner, &branch);
        counts.push(") notes");
        let counts = counts.build().fetch_one(&mut *db).await?;
        let total: i64 = counts.try_get("total")?;
        let mut available = 0.0;
        let mut weights = Vec::new();
        for (index, term) in terms.iter().enumerate() {
            let matches: i64 = counts.try_get(format!("t{index}").as_str())?;
            let weight = rarity(total, matches);
            available += weight;
            if matches > 0 {
                weights.push((term, weight));
            }
        }
        if weights.is_empty() {
            connection.release();
            return Ok(Vec::new());
        }

        // Rank by matched weight, then refine a bounded candidate set.
        let mut ranked = QueryBuilder::<MySql>::new("SELECT memory_id, keyword FROM (SELECT ");
        ranked.push("memory_id, (CAST(0 AS DOUBLE)");
        for (term, weight) in &weights {
            ranked
                .push(" + CASE WHEN LOWER(content) LIKE ")
                .push_bind(format!("%{term}%"))
                .push(" THEN ")
                .push_bind(*weight)
                .push(" ELSE CAST(0 AS DOUBLE) END");
        }
        ranked.push(") AS keyword FROM inline_memory_records WHERE");
        recall.push_scope(&mut ranked, owner, &branch);
        ranked
            .push(") notes WHERE keyword > 0 ORDER BY keyword DESC, memory_id DESC LIMIT ")
            .push_bind((recall.limit as i64 * 3).max(20));
        let keyword: HashMap<String, f64> = ranked
            .build()
            .fetch_all(&mut *db)
            .await?
            .iter()
            .map(|row| {
                let matched: f64 = row.try_get("keyword")?;
                Ok((row.try_get("memory_id")?, matched / available))
            })
            .collect::<Result<_, sqlx::Error>>()?;
        if keyword.is_empty() {
            connection.release();
            return Ok(Vec::new());
        }

        let ids = || keyword.keys().map(String::as_str);
        let mut rows = QueryBuilder::<MySql>::new(format!(
            "SELECT {RECORD_COLUMNS} FROM inline_memory_records WHERE"
        ));
        recall.push_scope(&mut rows, owner, &branch);
        push_list(&mut rows, "memory_id", ids());
        let rows = rows.build().fetch_all(&mut *db).await?;
        let mut feedback = QueryBuilder::<MySql>::new(
            "SELECT memory_id, COUNT(*) AS total,
                    COUNT(CASE WHEN signal_kind = 'useful' THEN 1 END) AS useful
             FROM inline_memory_feedback WHERE owner_id = ",
        );
        feedback.push_bind(owner.to_owned());
        push_list(&mut feedback, "memory_id", ids());
        feedback.push(" GROUP BY memory_id");
        let feedback: HashMap<String, f64> = feedback
            .build()
            .fetch_all(&mut *db)
            .await?
            .iter()
            .map(|row| {
                let useful: i64 = row.try_get("useful")?;
                let negative = row.try_get::<i64, _>("total")? - useful;
                Ok((
                    row.try_get("memory_id")?,
                    useful as f64 - 0.5 * negative as f64,
                ))
            })
            .collect::<Result<_, sqlx::Error>>()?;
        connection.release();

        let now = now();
        let mut found = Vec::with_capacity(rows.len());
        for row in &rows {
            let record = Record::read(row)?;
            let same_session =
                recall.session.is_some() && record.session_id.as_deref() == recall.session;
            if let Some(score) = score(
                keyword.get(&record.memory_id).copied().unwrap_or(0.0),
                &record,
                feedback.get(&record.memory_id).copied().unwrap_or(0.0),
                same_session,
                now,
            ) {
                found.push((record, score));
            }
        }
        found.sort_by(|(a, left), (b, right)| {
            right
                .total_cmp(left)
                .then_with(|| b.memory_id.cmp(&a.memory_id))
        });
        found.truncate(recall.limit);
        Ok(found)
    }

    /// Group related recent notes for the calling model to summarize.
    pub(super) async fn reflect(&self, owner: &str, params: Params<'_>) -> Outcome<Value> {
        if params
            .text("mode")?
            .is_some_and(|mode| mode != "candidates")
        {
            return Err(Failure::invalid(
                "inline memory reflects in candidates mode",
            ));
        }
        let mut connection = self.read_connection().await?;
        let branch = active_branch(connection.connection_mut(), owner).await?;
        let mut sql = QueryBuilder::<MySql>::new(format!(
            "SELECT {RECORD_COLUMNS} FROM inline_memory_records WHERE"
        ));
        push_live(&mut sql, owner, &branch);
        sql.push(" AND memory_type = 'semantic' ORDER BY memory_id DESC LIMIT ")
            .push_bind(REFLECT_NOTES);
        let notes = sql
            .build()
            .fetch_all(connection.connection_mut())
            .await?
            .iter()
            .map(Record::read)
            .collect::<Result<Vec<_>, _>>()?;
        connection.release();
        let related = related_pairs(&notes, RELATED_NOTES);
        let candidates: Vec<_> = components(notes.len(), &related)
            .into_iter()
            .filter(|group| {
                let sessions: HashSet<_> = group
                    .iter()
                    .filter_map(|&index| notes[index].session_id.as_deref())
                    .collect();
                group.len() >= 3 && sessions.len() >= 2
            })
            .map(|group| {
                json!({
                    "signal": "semantic_cluster",
                    "importance": 0.5 + (group.len() as f64 * 0.05).min(0.3),
                    "memories": group
                        .iter()
                        .map(|&index| json!({
                            "memory_id": notes[index].memory_id,
                            "content": notes[index].content,
                        }))
                        .collect::<Vec<_>>(),
                })
            })
            .collect();
        Ok(json!({"candidates": candidates, "scenes_created": 0}))
    }

    /// Report current notes that overlap enough to need a human or model
    /// decision. Nothing is changed: shared words cannot prove a conflict.
    pub(super) async fn consolidate(&self, owner: &str, params: Params<'_>) -> Outcome<Value> {
        let force = params.flag("force")?;
        let mut writer = Writer::begin(self, owner).await?;
        if let Some(skipped) = writer
            .cooldown("consolidated_at", CONSOLIDATE_COOLDOWN_SECS, force)
            .await?
        {
            return Ok(skipped);
        }
        let mut sql = QueryBuilder::<MySql>::new(format!(
            "SELECT {RECORD_COLUMNS} FROM inline_memory_records WHERE"
        ));
        push_live(&mut sql, owner, &writer.branch);
        sql.push(" AND memory_type <> 'working' ORDER BY memory_id DESC LIMIT 200");
        let notes = sql
            .build()
            .fetch_all(&mut *writer.tx)
            .await?
            .iter()
            .map(Record::read)
            .collect::<Result<Vec<_>, _>>()?;
        writer.commit().await?;
        let overlapping: Vec<_> = related_pairs(&notes, OVERLAPPING_NOTES)
            .into_iter()
            .map(|(a, b)| (&notes[a], &notes[b]))
            .filter(|(a, b)| a.memory_type == b.memory_type && a.subject_id == b.subject_id)
            .collect();
        let warnings: Vec<_> = overlapping
            .iter()
            .take(20)
            .map(|(a, b)| {
                format!(
                    "Memories {} and {} overlap; correct or remove one if they disagree.",
                    a.memory_id, b.memory_id
                )
            })
            .collect();
        Ok(json!({
            "status": "completed",
            "conflicts_detected": overlapping.len(),
            "orphaned_scenes": 0, "promoted": 0, "demoted": 0,
            "warnings": warnings,
            "decision_count": 0,
        }))
    }

    pub(super) async fn probe(&self) -> Result<(), sqlx::Error> {
        query("SELECT 1 FROM inline_memory_owners LIMIT 1")
            .fetch_optional(self.pool.get())
            .await
            .map(|_| ())
    }
}

/// Pairs of notes whose terms overlap by at least `threshold` (Jaccard).
fn related_pairs(notes: &[Record], threshold: f64) -> Vec<(usize, usize)> {
    let sets: Vec<HashSet<String>> = notes
        .iter()
        .map(|note| terms(&note.content).into_iter().collect())
        .collect();
    let mut pairs = Vec::new();
    for (a, left) in sets.iter().enumerate() {
        for (b, right) in sets.iter().enumerate().skip(a + 1) {
            let shared = left.intersection(right).count();
            let all = left.len() + right.len() - shared;
            if all > 0 && shared as f64 / all as f64 >= threshold {
                pairs.push((a, b));
            }
        }
    }
    pairs
}

fn components(size: usize, pairs: &[(usize, usize)]) -> Vec<Vec<usize>> {
    let mut group: Vec<usize> = (0..size).collect();
    for &(a, b) in pairs {
        let (from, to) = (group[a].max(group[b]), group[a].min(group[b]));
        group
            .iter_mut()
            .filter(|g| **g == from)
            .for_each(|g| *g = to);
    }
    let mut members: Vec<Vec<usize>> = vec![Vec::new(); size];
    for (index, root) in group.into_iter().enumerate() {
        members[root].push(index);
    }
    members.retain(|group| !group.is_empty());
    members
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn terms_are_wildcard_free_and_split_unspaced_scripts() {
        assert_eq!(
            terms("Use_Rust, 100% use rust! a"),
            ["use", "rust", "100", "a"]
        );
        assert_eq!(terms("数据库 v2迁移"), ["数据", "据库", "v2", "迁移"]);
        assert!(terms("%_\\ --").is_empty());
        let long = query_terms(&(0..40).map(|n| format!("w{n} ")).collect::<String>());
        assert_eq!(long.len(), MAX_TERMS);
    }

    #[test]
    fn rare_terms_outweigh_common_ones() {
        assert!(rarity(100, 1) > rarity(100, 50));
        assert!(rarity(100, 50) > rarity(100, 100));
        assert!(rarity(1, 1) > 0.0);
    }

    #[test]
    fn related_notes_form_connected_groups() {
        assert_eq!(
            components(5, &[(0, 3), (3, 4)]),
            [vec![0, 3, 4], vec![1], vec![2]]
        );
    }
}
