//! Current records: writes, exact reads, feedback and maintenance.
//!
//! Every mutation locks its owner's row first, so one owner's changes form a
//! single sequence of revisions. A record version is visible from
//! `valid_from` until `valid_to`. Snapshots name a revision, and closed
//! versions are kept only while a snapshot can still see them.

use astra_core::{matrixone_null_shape_comment, matrixone_statement_with_null_shape};
use chrono::{NaiveDateTime, Utc};
use serde_json::{Value, json};
use sqlx::{MySql, MySqlConnection, QueryBuilder, Row, mysql::MySqlRow, query};

use super::schema::RECORD_COLUMNS;
use super::{
    Failure, MAIN_BRANCH, MAX_CONTENT_BYTES, MAX_METADATA_BYTES, Outcome, Params, SqlMemory,
    TRUST_TIERS, TrustTier, memory_type, new_id, sensitivity, trust_tier,
};
use crate::cancellation_safe_db::{CancellationSafePoolConnection, CancellationSafeTransaction};

/// `valid_to` of a version that is still current.
pub(super) const LIVE: i64 = i64::MAX;
/// Notes whose confidence decays below this are quarantined by governance.
const QUARANTINE_CONFIDENCE: f64 = 0.2;
const GOVERNANCE_COOLDOWN_SECS: i64 = 3600;

pub(super) struct Record {
    pub memory_id: String,
    pub lineage_id: String,
    pub subject_id: Option<String>,
    pub session_id: Option<String>,
    pub memory_type: String,
    pub trust_tier: TrustTier,
    pub initial_confidence: f64,
    pub content: String,
    pub extra_metadata: Option<String>,
    pub observed_at: NaiveDateTime,
    pub created_at: NaiveDateTime,
}

impl Record {
    pub fn read(row: &MySqlRow) -> Result<Self, sqlx::Error> {
        let tier: String = row.try_get("trust_tier")?;
        Ok(Self {
            memory_id: row.try_get("memory_id")?,
            lineage_id: row.try_get("lineage_id")?,
            subject_id: row.try_get("subject_id")?,
            session_id: row.try_get("session_id")?,
            memory_type: row.try_get("memory_type")?,
            trust_tier: trust_tier(&tier)
                .map_err(|_| sqlx::Error::Protocol("invalid stored trust tier".into()))?,
            initial_confidence: row.try_get("initial_confidence")?,
            content: row.try_get("content")?,
            extra_metadata: row.try_get("extra_metadata")?,
            observed_at: row.try_get("observed_at")?,
            created_at: row.try_get("created_at")?,
        })
    }

    pub fn to_json(&self, owner: &str, score: Option<f64>) -> Value {
        let mut value = json!({
            "memory_id": self.memory_id,
            "user_id": owner,
            "subject_id": self.subject_id,
            "session_id": self.session_id,
            "memory_type": self.memory_type,
            "content": self.content,
            "trust_tier": self.trust_tier.name,
            "initial_confidence": self.initial_confidence,
            "is_active": true,
            "observed_at": rfc3339(self.observed_at),
            "created_at": rfc3339(self.created_at),
            "retrieval_score": score,
        });
        if let Some(metadata) = &self.extra_metadata
            && let Ok(metadata) = serde_json::from_str::<Value>(metadata)
        {
            value["extra_metadata"] = metadata;
        }
        value
    }
}

pub(super) fn rfc3339(time: NaiveDateTime) -> String {
    time.and_utc()
        .to_rfc3339_opts(chrono::SecondsFormat::Micros, true)
}

/// DATETIME(6) precision, so a returned time equals the stored one.
pub(super) fn now() -> NaiveDateTime {
    use chrono::SubsecRound;
    Utc::now().naive_utc().trunc_subsecs(6)
}

/// Append the predicate for current versions on one owner's branch.
pub(super) fn push_live(sql: &mut QueryBuilder<MySql>, owner: &str, branch: &str) {
    sql.push(" owner_id = ")
        .push_bind(owner.to_owned())
        .push(" AND branch = ")
        .push_bind(branch.to_owned())
        .push(" AND valid_to = ")
        .push_bind(LIVE);
}

pub(super) fn push_list<'a>(
    sql: &mut QueryBuilder<MySql>,
    column: &str,
    values: impl IntoIterator<Item = &'a str>,
) {
    sql.push(format!(" AND {column} IN ("));
    let mut list = sql.separated(", ");
    for value in values {
        list.push_bind(value.to_owned());
    }
    sql.push(")");
}

/// An exclusive mutation of one owner's memory. Dropping it without
/// [`Writer::commit`] rolls everything back.
pub(super) struct Writer {
    pub tx: CancellationSafeTransaction,
    pub owner: String,
    /// Branch checked out when the lock was taken.
    pub branch: String,
    /// Revision this mutation creates.
    pub revision: i64,
    /// Latest revision a snapshot can see, or -1 without snapshots.
    sealed: i64,
}

impl Writer {
    pub async fn begin(memory: &SqlMemory, owner: &str) -> Outcome<Self> {
        const LOCK: &str = "SELECT active_branch, revision FROM inline_memory_owners
             WHERE owner_id = ? FOR UPDATE";
        let mut tx = CancellationSafeTransaction::begin(memory.pool.get()).await?;
        let mut state = query(LOCK).bind(owner).fetch_optional(&mut *tx).await?;
        if state.is_none() {
            // A concurrent first write may win; the lock below then waits.
            query(
                "INSERT IGNORE INTO inline_memory_owners (owner_id, active_branch, revision)
                 VALUES (?, ?, 0)",
            )
            .bind(owner)
            .bind(MAIN_BRANCH)
            .execute(&mut *tx)
            .await?;
            state = query(LOCK).bind(owner).fetch_optional(&mut *tx).await?;
        }
        let state = state.ok_or(sqlx::Error::RowNotFound)?;
        let sealed: Option<i64> = query(
            "SELECT MAX(revision) AS revision FROM inline_memory_snapshots WHERE owner_id = ?",
        )
        .bind(owner)
        .fetch_one(&mut *tx)
        .await?
        .try_get("revision")?;
        Ok(Self {
            tx,
            owner: owner.to_owned(),
            branch: state.try_get("active_branch")?,
            revision: state.try_get::<i64, _>("revision")? + 1,
            sealed: sealed.unwrap_or(-1),
        })
    }

    pub async fn commit(mut self) -> Outcome<()> {
        query("UPDATE inline_memory_owners SET revision = ? WHERE owner_id = ?")
            .bind(self.revision)
            .bind(&self.owner)
            .execute(&mut *self.tx)
            .await?;
        self.tx.commit().await?;
        Ok(())
    }

    /// From now on, versions visible at `revision` must be kept when closed.
    pub fn seal(&mut self, revision: i64) {
        self.sealed = self.sealed.max(revision);
    }

    /// Retire current versions, keeping only those a snapshot still needs.
    pub async fn close(&mut self, branch: &str, ids: &[String]) -> Outcome<u64> {
        let mut closed = 0;
        for chunk in ids.chunks(500) {
            let ids = || chunk.iter().map(String::as_str);
            let mut delete = QueryBuilder::<MySql>::new("DELETE FROM inline_memory_records WHERE");
            push_live(&mut delete, &self.owner, branch);
            delete.push(" AND valid_from > ").push_bind(self.sealed);
            push_list(&mut delete, "memory_id", ids());
            closed += delete.build().execute(&mut *self.tx).await?.rows_affected();
            let mut retire =
                QueryBuilder::<MySql>::new("UPDATE inline_memory_records SET valid_to = ");
            retire.push_bind(self.revision).push(" WHERE");
            push_live(&mut retire, &self.owner, branch);
            push_list(&mut retire, "memory_id", ids());
            closed += retire.build().execute(&mut *self.tx).await?.rows_affected();
        }
        Ok(closed)
    }

    pub async fn insert(&mut self, record: &Record) -> Outcome<()> {
        let sql = sqlx::AssertSqlSafe(format!(
            "INSERT INTO inline_memory_records
             (owner_id, branch, valid_from, valid_to, created_revision, {RECORD_COLUMNS})
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        ));
        query(matrixone_statement_with_null_shape(
            sql,
            [
                record.subject_id.is_some(),
                record.session_id.is_some(),
                record.extra_metadata.is_some(),
            ],
        ))
        .bind(&self.owner)
        .bind(&self.branch)
        .bind(self.revision)
        .bind(LIVE)
        .bind(self.revision)
        .bind(&record.memory_id)
        .bind(&record.lineage_id)
        .bind(&record.subject_id)
        .bind(&record.session_id)
        .bind(&record.memory_type)
        .bind(record.trust_tier.name)
        .bind(record.initial_confidence)
        .bind(&record.content)
        .bind(&record.extra_metadata)
        .bind(record.observed_at)
        .bind(record.created_at)
        .execute(&mut *self.tx)
        .await?;
        Ok(())
    }

    /// The current note with the same text in the same place. Subjects never
    /// supersede each other, nor do working notes of different sessions.
    async fn duplicate(&mut self, record: &Record) -> Outcome<Option<(String, String)>> {
        let mut sql = QueryBuilder::<MySql>::new(
            "SELECT memory_id, lineage_id FROM inline_memory_records WHERE",
        );
        push_live(&mut sql, &self.owner, &self.branch);
        sql.push(" AND memory_type = ")
            .push_bind(record.memory_type.clone())
            .push(" AND subject_id <=> ")
            .push_bind(record.subject_id.clone());
        if record.memory_type == "working" {
            sql.push(" AND session_id <=> ")
                .push_bind(record.session_id.clone());
        }
        sql.push(" AND content = ")
            .push_bind(record.content.clone())
            .push(" ORDER BY memory_id DESC LIMIT 1")
            .push(matrixone_null_shape_comment([
                record.subject_id.is_some(),
                record.session_id.is_some(),
            ]));
        Ok(sql
            .build()
            .fetch_optional(&mut *self.tx)
            .await?
            .map(|row| {
                Ok::<_, sqlx::Error>((row.try_get("memory_id")?, row.try_get("lineage_id")?))
            })
            .transpose()?)
    }
}

pub(super) async fn active_branch(
    connection: &mut MySqlConnection,
    owner: &str,
) -> Result<String, sqlx::Error> {
    query("SELECT active_branch FROM inline_memory_owners WHERE owner_id = ?")
        .bind(owner)
        .fetch_optional(connection)
        .await?
        .map_or_else(
            || Ok(MAIN_BRANCH.to_owned()),
            |row| row.try_get("active_branch"),
        )
}

async fn live_record(
    connection: &mut MySqlConnection,
    owner: &str,
    branch: &str,
    id: &str,
) -> Outcome<Option<Record>> {
    let mut sql = QueryBuilder::<MySql>::new(format!(
        "SELECT {RECORD_COLUMNS} FROM inline_memory_records WHERE"
    ));
    push_live(&mut sql, owner, branch);
    sql.push(" AND memory_id = ").push_bind(id.to_owned());
    Ok(sql
        .build()
        .fetch_optional(connection)
        .await?
        .as_ref()
        .map(Record::read)
        .transpose()?)
}

fn screened(content: &str) -> Outcome<String> {
    if content.len() > MAX_CONTENT_BYTES {
        return Err(Failure::invalid("content exceeds 32 KiB limit"));
    }
    sensitivity::screen(content)
        .map(Into::into)
        .map_err(|label| {
            // Callers recognize this exact v1 message.
            Failure::new(
                reqwest::StatusCode::FORBIDDEN,
                format!("Blocked: Memory blocked: contains sensitive content ({label})"),
            )
        })
}

impl SqlMemory {
    pub(super) async fn read_connection(&self) -> Outcome<CancellationSafePoolConnection> {
        Ok(CancellationSafePoolConnection::acquire(self.pool.get()).await?)
    }

    pub(super) async fn store(&self, owner: &str, params: Params<'_>) -> Outcome<Value> {
        params.reject_branch()?;
        let content = screened(params.required("content")?)?;
        let tier = trust_tier(params.text("trust_tier")?.unwrap_or("T1"))?;
        let confidence = match &params.0["initial_confidence"] {
            Value::Null => tier.confidence,
            value => value
                .as_f64()
                .filter(|value| (0.0..=1.0).contains(value))
                .ok_or_else(|| Failure::invalid("initial_confidence must be between 0 and 1"))?,
        };
        let created_at = now();
        let observed_at = match params.text("observed_at")? {
            None => created_at,
            Some(value) => chrono::DateTime::parse_from_rfc3339(value)
                .map(|time| time.naive_utc())
                .ok()
                .filter(|time| *time <= created_at)
                .ok_or_else(|| {
                    Failure::invalid(
                        "observed_at must be an RFC 3339 time that is not in the future",
                    )
                })?,
        };
        let metadata = match &params.0["extra_metadata"] {
            Value::Null => None,
            value @ Value::Object(_) => Some(value.to_string()),
            _ => return Err(Failure::invalid("extra_metadata must be an object")),
        };
        if metadata
            .as_ref()
            .is_some_and(|m| m.len() > MAX_METADATA_BYTES)
        {
            return Err(Failure::invalid("extra_metadata exceeds 32 KiB limit"));
        }
        let memory_id = new_id();
        let mut record = Record {
            lineage_id: memory_id.clone(),
            memory_id,
            subject_id: params.scope("subject_id")?.map(str::to_owned),
            session_id: params.scope("session_id")?.map(str::to_owned),
            memory_type: memory_type(params.text("memory_type")?.unwrap_or("semantic"))?.into(),
            trust_tier: tier,
            initial_confidence: confidence,
            content,
            extra_metadata: metadata,
            observed_at,
            created_at,
        };
        let mut writer = Writer::begin(self, owner).await?;
        if let Some((previous, lineage)) = writer.duplicate(&record).await? {
            record.lineage_id = lineage;
            let branch = writer.branch.clone();
            writer.close(&branch, &[previous]).await?;
        }
        writer.insert(&record).await?;
        writer.commit().await?;
        Ok(record.to_json(owner, None))
    }

    pub(super) async fn correct(
        &self,
        owner: &str,
        id: Option<&str>,
        params: Params<'_>,
    ) -> Outcome<Value> {
        params.reject_branch()?;
        let content = screened(params.required("new_content")?)?;
        let id = match id.or(params.text("memory_id")?) {
            Some(id) => id.to_owned(),
            None => self
                .best_match(owner, params.required("query")?)
                .await?
                .ok_or_else(|| Failure::not_found("no memory matches the correction query"))?,
        };
        let mut writer = Writer::begin(self, owner).await?;
        let branch = writer.branch.clone();
        let previous = live_record(&mut writer.tx, owner, &branch, &id)
            .await?
            .ok_or_else(|| Failure::not_found(&id))?;
        let created_at = now();
        let record = Record {
            memory_id: new_id(),
            trust_tier: trust_tier("T2")?,
            content,
            observed_at: created_at,
            created_at,
            ..previous
        };
        writer.close(&branch, &[id]).await?;
        writer.insert(&record).await?;
        writer.commit().await?;
        Ok(record.to_json(owner, None))
    }

    pub(super) async fn purge(&self, owner: &str, params: Params<'_>) -> Outcome<Value> {
        params.reject_branch()?;
        let ids = params.strings("memory_ids")?;
        if ids.is_empty() || ids.len() > 500 {
            return Err(Failure::invalid("memory_ids must name 1 to 500 memories"));
        }
        Ok(json!({"purged": self.forget(owner, &ids).await?}))
    }

    pub(super) async fn forget(&self, owner: &str, ids: &[&str]) -> Outcome<u64> {
        let ids: Vec<String> = ids.iter().map(|id| id.to_string()).collect();
        let mut writer = Writer::begin(self, owner).await?;
        let branch = writer.branch.clone();
        let closed = writer.close(&branch, &ids).await?;
        writer.commit().await?;
        Ok(closed)
    }

    pub(super) async fn get(&self, owner: &str, id: &str) -> Outcome<Value> {
        let mut connection = self.read_connection().await?;
        let branch = active_branch(connection.connection_mut(), owner).await?;
        let record = live_record(connection.connection_mut(), owner, &branch, id).await?;
        connection.release();
        Ok(record.map_or(Value::Null, |record| record.to_json(owner, None)))
    }

    pub(super) async fn list(&self, owner: &str, params: Params<'_>) -> Outcome<Value> {
        params.reject_branch()?;
        let limit = params.integer("limit", 50)?.clamp(1, 500);
        let mut connection = self.read_connection().await?;
        let branch = active_branch(connection.connection_mut(), owner).await?;
        let mut sql = QueryBuilder::<MySql>::new(format!(
            "SELECT {RECORD_COLUMNS} FROM inline_memory_records WHERE"
        ));
        push_live(&mut sql, owner, &branch);
        if let Some(kind) = params.text("memory_type")? {
            sql.push(" AND memory_type = ")
                .push_bind(memory_type(kind)?);
        }
        if let Some(tier) = params.text("trust_tier")? {
            sql.push(" AND trust_tier = ")
                .push_bind(trust_tier(tier)?.name);
        }
        for key in ["session_id", "subject_id"] {
            if let Some(value) = params.scope(key)? {
                sql.push(format!(" AND {key} = "))
                    .push_bind(value.to_owned());
            }
        }
        if let Some(cursor) = params.text("cursor")? {
            if !astra_memoria::valid_list_cursor(cursor) {
                return Err(Failure::invalid("invalid cursor"));
            }
            sql.push(" AND memory_id < ")
                .push_bind(cursor.to_ascii_lowercase());
        }
        sql.push(" ORDER BY memory_id DESC LIMIT ")
            .push_bind(limit + 1);
        let rows = sql.build().fetch_all(connection.connection_mut()).await?;
        connection.release();
        let more = rows.len() as i64 > limit;
        let items = rows
            .iter()
            .take(limit as usize)
            .map(|row| Record::read(row).map(|record| record.to_json(owner, None)))
            .collect::<Result<Vec<_>, _>>()?;
        let next = items
            .last()
            .filter(|_| more)
            .map(|item| item["memory_id"].clone());
        Ok(json!({"items": items, "next_cursor": next}))
    }

    pub(super) async fn feedback(
        &self,
        owner: &str,
        id: &str,
        params: Params<'_>,
    ) -> Outcome<Value> {
        let signal = params.required("signal")?;
        if !matches!(signal, "useful" | "irrelevant" | "outdated" | "wrong") {
            return Err(Failure::invalid(
                "signal must be useful, irrelevant, outdated or wrong",
            ));
        }
        let context = params.text("context")?.map(screened).transpose()?;
        // The owner lock keeps feedback from outliving a concurrent deletion.
        let mut writer = Writer::begin(self, owner).await?;
        let branch = writer.branch.clone();
        if live_record(&mut writer.tx, owner, &branch, id)
            .await?
            .is_none()
        {
            return Err(Failure::not_found(id));
        }
        let feedback_id = new_id();
        query(matrixone_statement_with_null_shape(
            "INSERT INTO inline_memory_feedback
             (owner_id, memory_id, feedback_id, signal_kind, context, created_at)
             VALUES (?, ?, ?, ?, ?, ?)",
            [context.is_some()],
        ))
        .bind(owner)
        .bind(id)
        .bind(&feedback_id)
        .bind(signal)
        .bind(context)
        .bind(now())
        .execute(&mut *writer.tx)
        .await?;
        writer.commit().await?;
        Ok(json!({"feedback_id": feedback_id, "memory_id": id, "signal": signal}))
    }

    pub(super) async fn profile(&self, owner: &str) -> Outcome<Value> {
        let mut connection = self.read_connection().await?;
        let branch = active_branch(connection.connection_mut(), owner).await?;
        let mut notes =
            QueryBuilder::<MySql>::new("SELECT content FROM inline_memory_records WHERE");
        push_live(&mut notes, owner, &branch);
        notes.push(" AND memory_type = 'profile' ORDER BY memory_id DESC LIMIT 50");
        let notes = notes
            .build()
            .fetch_all(connection.connection_mut())
            .await?
            .iter()
            .map(|row| row.try_get::<String, _>("content"))
            .collect::<Result<Vec<_>, _>>()?;
        let mut stats = QueryBuilder::<MySql>::new(
            "SELECT memory_type, COUNT(*) AS total, SUM(initial_confidence) AS confidence,
                    MIN(observed_at) AS oldest, MAX(observed_at) AS newest
             FROM inline_memory_records WHERE",
        );
        push_live(&mut stats, owner, &branch);
        stats.push(" GROUP BY memory_type");
        let rows = stats.build().fetch_all(connection.connection_mut()).await?;
        connection.release();
        let (mut by_type, mut total, mut confidence) = (serde_json::Map::new(), 0i64, 0f64);
        let (mut oldest, mut newest) = (None::<NaiveDateTime>, None::<NaiveDateTime>);
        for row in &rows {
            let count: i64 = row.try_get("total")?;
            by_type.insert(row.try_get("memory_type")?, json!(count));
            total += count;
            confidence += row.try_get::<f64, _>("confidence")?;
            let first: NaiveDateTime = row.try_get("oldest")?;
            let last: NaiveDateTime = row.try_get("newest")?;
            oldest = Some(oldest.map_or(first, |time| time.min(first)));
            newest = newest.max(Some(last));
        }
        let average = if total == 0 {
            0.0
        } else {
            (confidence / total as f64 * 100.0).round() / 100.0
        };
        Ok(json!({
            "user_id": owner,
            "profile": notes.join("\n"),
            "stats": {
                "by_type": by_type, "total": total, "avg_confidence": average,
                "oldest": oldest.map(rfc3339), "newest": newest.map(rfc3339),
            },
        }))
    }

    pub(super) async fn health_analyze(&self, owner: &str) -> Outcome<Value> {
        let mut connection = self.read_connection().await?;
        let branch = active_branch(connection.connection_mut(), owner).await?;
        // A corrected note keeps the lineage of the note it replaced.
        let mut sql = QueryBuilder::<MySql>::new(
            "SELECT memory_type, COUNT(*) AS total,
                    AVG(initial_confidence) AS confidence,
                    COUNT(CASE WHEN lineage_id <> memory_id THEN 1 END) AS corrected,
                    CAST(AVG(TIMESTAMPDIFF(SECOND, observed_at, ",
        );
        sql.push_bind(now())
            .push(")) AS DOUBLE) AS age FROM inline_memory_records WHERE");
        push_live(&mut sql, owner, &branch);
        sql.push(" GROUP BY memory_type");
        let rows = sql.build().fetch_all(connection.connection_mut()).await?;
        connection.release();
        let mut report = serde_json::Map::new();
        for row in &rows {
            let total: i64 = row.try_get("total")?;
            let corrected: i64 = row.try_get("corrected")?;
            report.insert(
                row.try_get("memory_type")?,
                json!({
                    "total": total,
                    "avg_confidence": row.try_get::<f64, _>("confidence")?,
                    "contradiction_rate": corrected as f64 / total.max(1) as f64,
                    "avg_staleness_hours": row.try_get::<f64, _>("age")? / 3600.0,
                }),
            );
        }
        Ok(Value::Object(report))
    }

    pub(super) async fn governance(&self, owner: &str, params: Params<'_>) -> Outcome<Value> {
        let force = params.flag("force")?;
        let mut writer = Writer::begin(self, owner).await?;
        if let Some(skipped) = writer
            .cooldown("governed_at", GOVERNANCE_COOLDOWN_SECS, force)
            .await?
        {
            return Ok(skipped);
        }
        let branch = writer.branch.clone();
        let mut sql =
            QueryBuilder::<MySql>::new("SELECT memory_id FROM inline_memory_records WHERE");
        push_live(&mut sql, owner, &branch);
        sql.push(" AND initial_confidence * EXP(-TIMESTAMPDIFF(SECOND, observed_at, ")
            .push_bind(now())
            .push(") / 86400.0 / CASE trust_tier");
        for tier in TRUST_TIERS {
            sql.push(format!(
                " WHEN '{}' THEN {:.1}",
                tier.name, tier.half_life_days
            ));
        }
        sql.push(" END) < ").push_bind(QUARANTINE_CONFIDENCE);
        let expired = sql
            .build()
            .fetch_all(&mut *writer.tx)
            .await?
            .iter()
            .map(|row| row.try_get("memory_id"))
            .collect::<Result<Vec<String>, _>>()?;
        let mut report = json!({"quarantined": expired.len(), "orphan_graph_cleaned": 0});
        if !expired.is_empty() {
            // Quarantine must stay recoverable through an ordinary rollback.
            let name = format!("pre_governance_{}", Utc::now().timestamp_millis());
            writer.snapshot(&name).await?;
            writer.close(&branch, &expired).await?;
            report["snapshot_name"] = json!(name);
        }
        // Feedback has no reader once every version of its note is gone.
        report["cleaned_stale"] = json!(
            query(
                "DELETE FROM inline_memory_feedback WHERE owner_id = ? AND memory_id NOT IN
                 (SELECT memory_id FROM inline_memory_records WHERE owner_id = ?)",
            )
            .bind(owner)
            .bind(owner)
            .execute(&mut *writer.tx)
            .await?
            .rows_affected()
        );
        writer.commit().await?;
        Ok(report)
    }
}

impl Writer {
    /// Claim a maintenance run, or report how long the caller must wait.
    pub async fn cooldown(
        &mut self,
        column: &'static str,
        seconds: i64,
        force: bool,
    ) -> Outcome<Option<Value>> {
        let last: Option<NaiveDateTime> = query(sqlx::AssertSqlSafe(format!(
            "SELECT {column} AS last_run FROM inline_memory_owners WHERE owner_id = ?"
        )))
        .bind(&self.owner)
        .fetch_one(&mut *self.tx)
        .await?
        .try_get("last_run")?;
        let now = now();
        let remaining = last.map_or(0, |last| seconds - (now - last).num_seconds());
        if remaining > 0 && !force {
            return Ok(Some(
                json!({"skipped": true, "cooldown_remaining_s": remaining}),
            ));
        }
        query(sqlx::AssertSqlSafe(format!(
            "UPDATE inline_memory_owners SET {column} = ? WHERE owner_id = ?"
        )))
        .bind(now)
        .bind(&self.owner)
        .execute(&mut *self.tx)
        .await?;
        Ok(None)
    }
}
