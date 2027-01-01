//! Snapshots and branches over record versions.
//!
//! A snapshot only names a revision, so creating one copies nothing. A branch
//! copies the current records of `main` and then changes independently.

use std::collections::{HashMap, HashSet};

use serde_json::{Value, json};
use sqlx::{MySql, MySqlConnection, QueryBuilder, Row, query};

use super::schema::RECORD_COLUMNS;
use super::store::{LIVE, Writer, active_branch, now, push_list, push_live, rfc3339};
use super::{Failure, MAIN_BRANCH, Outcome, Params, SqlMemory, preview, text_result};

const MAX_SNAPSHOTS: i64 = 20;
const MAX_BRANCHES: i64 = 20;
const MAX_MERGE_CHANGES: i64 = 5000;

struct Branch {
    created_revision: i64,
    base_revision: i64,
    merged_revision: i64,
}

/// A current record present on one of two branches but not on the other.
struct Change {
    memory_id: String,
    lineage_id: String,
    created_revision: i64,
    content: String,
}

/// Names Astra generates before destructive operations. Only these may be
/// dropped to make room; a snapshot the user named is never evicted.
fn is_safety_snapshot(name: &str) -> bool {
    ["pre_forget_", "pre_update_", "pre_governance_"]
        .iter()
        .any(|prefix| {
            name.strip_prefix(prefix)
                .is_some_and(|rest| !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit()))
        })
}

async fn snapshot_revision(
    connection: &mut MySqlConnection,
    owner: &str,
    name: &str,
) -> Outcome<i64> {
    query("SELECT revision FROM inline_memory_snapshots WHERE owner_id = ? AND name = ?")
        .bind(owner)
        .bind(name)
        .fetch_optional(connection)
        .await?
        .ok_or_else(|| Failure::not_found(format!("Snapshot '{name}'")))?
        .try_get("revision")
        .map_err(Into::into)
}

async fn find_branch(connection: &mut MySqlConnection, owner: &str, name: &str) -> Outcome<Branch> {
    let row = query(
        "SELECT created_revision, base_revision, merged_revision
         FROM inline_memory_branches WHERE owner_id = ? AND name = ?",
    )
    .bind(owner)
    .bind(name)
    .fetch_optional(connection)
    .await?
    .ok_or_else(|| Failure::not_found(format!("Branch '{name}'")))?;
    Ok(Branch {
        created_revision: row.try_get("created_revision")?,
        base_revision: row.try_get("base_revision")?,
        merged_revision: row.try_get("merged_revision")?,
    })
}

/// A branch has no state at snapshots taken before it was created.
async fn require_branch_at(
    connection: &mut MySqlConnection,
    owner: &str,
    branch: &str,
    revision: i64,
) -> Outcome<()> {
    if branch != MAIN_BRANCH
        && find_branch(connection, owner, branch)
            .await?
            .created_revision
            > revision
    {
        return Err(Failure::conflict(format!(
            "The snapshot is older than branch '{branch}'. Check out 'main' first."
        )));
    }
    Ok(())
}

async fn changes(
    connection: &mut MySqlConnection,
    owner: &str,
    on: &str,
    missing_from: &str,
    limit: i64,
) -> Outcome<Vec<Change>> {
    // The preview needs few characters, while a note may have many.
    let mut sql = QueryBuilder::<MySql>::new(
        "SELECT memory_id, lineage_id, created_revision, LEFT(content, 100) AS content
         FROM inline_memory_records WHERE",
    );
    push_live(&mut sql, owner, on);
    sql.push(" AND memory_id NOT IN (SELECT memory_id FROM inline_memory_records WHERE");
    push_live(&mut sql, owner, missing_from);
    sql.push(") ORDER BY memory_id DESC LIMIT ")
        .push_bind(limit);
    Ok(sql
        .build()
        .fetch_all(connection)
        .await?
        .iter()
        .map(|row| {
            Ok(Change {
                memory_id: row.try_get("memory_id")?,
                lineage_id: row.try_get("lineage_id")?,
                created_revision: row.try_get("created_revision")?,
                content: row.try_get("content")?,
            })
        })
        .collect::<Result<_, sqlx::Error>>()?)
}

impl Writer {
    pub async fn snapshot(&mut self, name: &str) -> Outcome<()> {
        let existing: Vec<(String, i64)> = query(
            "SELECT name, revision FROM inline_memory_snapshots
             WHERE owner_id = ? ORDER BY revision, created_at, name",
        )
        .bind(&self.owner)
        .fetch_all(&mut *self.tx)
        .await?
        .iter()
        .map(|row| Ok((row.try_get("name")?, row.try_get("revision")?)))
        .collect::<Result<_, sqlx::Error>>()?;
        if existing.iter().any(|(known, _)| known == name) {
            return Err(Failure::conflict(format!(
                "Snapshot '{name}' already exists. Choose a different name."
            )));
        }
        if existing.len() as i64 >= MAX_SNAPSHOTS {
            let oldest = existing
                .iter()
                .position(|(name, _)| is_safety_snapshot(name))
                .ok_or_else(|| {
                    Failure::conflict(format!("Snapshot limit reached ({MAX_SNAPSHOTS})."))
                })?;
            self.evict(&existing, oldest).await?;
        }
        // The state before this mutation is what the snapshot must restore.
        let revision = self.revision - 1;
        let mut count =
            QueryBuilder::<MySql>::new("SELECT COUNT(*) AS total FROM inline_memory_records WHERE");
        push_live(&mut count, &self.owner, &self.branch);
        let count: i64 = count
            .build()
            .fetch_one(&mut *self.tx)
            .await?
            .try_get("total")?;
        query(
            "INSERT INTO inline_memory_snapshots
             (owner_id, name, revision, memory_count, created_at) VALUES (?, ?, ?, ?, ?)",
        )
        .bind(&self.owner)
        .bind(name)
        .bind(revision)
        .bind(count)
        .bind(now())
        .execute(&mut *self.tx)
        .await?;
        self.seal(revision);
        Ok(())
    }

    /// Delete a snapshot and the closed versions only it could still see.
    async fn evict(&mut self, snapshots: &[(String, i64)], index: usize) -> Outcome<()> {
        query("DELETE FROM inline_memory_snapshots WHERE owner_id = ? AND name = ?")
            .bind(&self.owner)
            .bind(&snapshots[index].0)
            .execute(&mut *self.tx)
            .await?;
        let before = index.checked_sub(1).map_or(-1, |i| snapshots[i].1);
        // The snapshot being created sees every version current right now.
        let after = snapshots
            .get(index + 1)
            .map_or(self.revision - 1, |next| next.1);
        query(
            "DELETE FROM inline_memory_records
             WHERE owner_id = ? AND valid_from > ? AND valid_to <= ?",
        )
        .bind(&self.owner)
        .bind(before)
        .bind(after)
        .execute(&mut *self.tx)
        .await?;
        Ok(())
    }

    async fn copy_live(&mut self, from: &str, to: &str, ids: &[String]) -> Outcome<()> {
        for chunk in ids.chunks(500) {
            let mut sql = QueryBuilder::<MySql>::new(
                "INSERT INTO inline_memory_records
                 (owner_id, branch, valid_from, valid_to, created_revision, ",
            );
            sql.push(RECORD_COLUMNS)
                .push(") SELECT owner_id, ")
                .push_bind(to.to_owned())
                .push(", ")
                .push_bind(self.revision)
                .push(", valid_to, ")
                .push_bind(self.revision)
                .push(", ")
                .push(RECORD_COLUMNS)
                .push(" FROM inline_memory_records WHERE");
            push_live(&mut sql, &self.owner, from);
            push_list(&mut sql, "memory_id", chunk.iter().map(String::as_str));
            sql.build().execute(&mut *self.tx).await?;
        }
        Ok(())
    }

    /// Make the versions of `from` visible at `revision` current on `to`.
    async fn restore(&mut self, from: &str, to: &str, revision: i64) -> Outcome<()> {
        let mut sql = QueryBuilder::<MySql>::new(
            "INSERT INTO inline_memory_records
             (owner_id, branch, valid_from, valid_to, created_revision, ",
        );
        sql.push(RECORD_COLUMNS)
            .push(") SELECT owner_id, ")
            .push_bind(to.to_owned())
            .push(", ")
            .push_bind(self.revision)
            .push(", ")
            .push_bind(LIVE)
            .push(", created_revision, ")
            .push(RECORD_COLUMNS)
            .push(" FROM inline_memory_records WHERE owner_id = ")
            .push_bind(self.owner.clone())
            .push(" AND branch = ")
            .push_bind(from.to_owned())
            .push(" AND valid_from <= ")
            .push_bind(revision)
            .push(" AND valid_to > ")
            .push_bind(revision);
        if from == to {
            // Versions that never closed are still current.
            sql.push(" AND valid_to < ").push_bind(LIVE);
        }
        sql.build().execute(&mut *self.tx).await?;
        Ok(())
    }
}

impl SqlMemory {
    pub(super) async fn create_snapshot(&self, owner: &str, params: Params<'_>) -> Outcome<Value> {
        let name = params.required("name")?;
        astra_memoria::validate_snapshot_name(name).map_err(Failure::invalid)?;
        let mut writer = Writer::begin(self, owner).await?;
        writer.snapshot(name).await?;
        writer.commit().await?;
        Ok(text_result(format!("Snapshot '{name}' created")))
    }

    pub(super) async fn snapshots(&self, owner: &str, params: Params<'_>) -> Outcome<Value> {
        let limit = params.integer("limit", MAX_SNAPSHOTS)?.clamp(0, 500);
        let offset = params.integer("offset", 0)?.max(0);
        let rows = query(
            "SELECT name, memory_count, created_at FROM inline_memory_snapshots
             WHERE owner_id = ? ORDER BY created_at DESC, name DESC",
        )
        .bind(owner)
        .fetch_all(self.pool.get())
        .await?;
        let page = rows
            .iter()
            .skip(offset as usize)
            .take(limit as usize)
            .map(|row| {
                Ok(json!({
                    "name": row.try_get::<String, _>("name")?,
                    "timestamp": rfc3339(row.try_get("created_at")?),
                    "memory_count": row.try_get::<i64, _>("memory_count")?,
                }))
            })
            .collect::<Result<Vec<Value>, sqlx::Error>>()?;
        let listing = page
            .iter()
            .map(|item| {
                format!(
                    "{} ({} memories, {})",
                    item["name"].as_str().unwrap_or_default(),
                    item["memory_count"],
                    item["timestamp"].as_str().unwrap_or_default()
                )
            })
            .collect::<Vec<_>>()
            .join("\n");
        Ok(json!({
            "total": rows.len(), "limit": limit, "offset": offset,
            "has_more": offset as usize + page.len() < rows.len(),
            "result": if page.is_empty() { "No snapshots.".into() } else { listing },
            "snapshots": page,
        }))
    }

    /// Return the checked-out branch to its state at a snapshot. The snapshot
    /// itself and all later snapshots stay available.
    pub(super) async fn rollback(&self, owner: &str, name: &str) -> Outcome<Value> {
        let mut writer = Writer::begin(self, owner).await?;
        let branch = writer.branch.clone();
        let revision = snapshot_revision(&mut writer.tx, owner, name).await?;
        require_branch_at(&mut writer.tx, owner, &branch, revision).await?;
        let mut newer =
            QueryBuilder::<MySql>::new("SELECT memory_id FROM inline_memory_records WHERE");
        push_live(&mut newer, owner, &branch);
        newer.push(" AND valid_from > ").push_bind(revision);
        let newer = newer
            .build()
            .fetch_all(&mut *writer.tx)
            .await?
            .iter()
            .map(|row| row.try_get("memory_id"))
            .collect::<Result<Vec<String>, _>>()?;
        writer.close(&branch, &newer).await?;
        writer.restore(&branch, &branch, revision).await?;
        writer.commit().await?;
        Ok(text_result(format!("Rolled back to snapshot '{name}'")))
    }

    pub(super) async fn diff_snapshot(
        &self,
        owner: &str,
        name: &str,
        params: Params<'_>,
    ) -> Outcome<Value> {
        let limit = params.integer("limit", 50)?.clamp(0, 200);
        let mut connection = self.read_connection().await?;
        let db = connection.connection_mut();
        let branch = active_branch(db, owner).await?;
        let revision = snapshot_revision(db, owner, name).await?;
        require_branch_at(db, owner, &branch, revision).await?;
        let now_visible = (LIVE - 1, LIVE - 1);
        let then_visible = (revision, revision);
        let visible = |sql: &mut QueryBuilder<MySql>, (from, to): (i64, i64)| {
            sql.push(" owner_id = ")
                .push_bind(owner.to_owned())
                .push(" AND branch = ")
                .push_bind(branch.clone())
                .push(" AND valid_from <= ")
                .push_bind(from)
                .push(" AND valid_to > ")
                .push_bind(to);
        };
        let mut counts = Vec::new();
        let mut differences = Vec::new();
        for (side, other) in [(then_visible, now_visible), (now_visible, then_visible)] {
            let mut count = QueryBuilder::<MySql>::new(
                "SELECT COUNT(*) AS total FROM inline_memory_records WHERE",
            );
            visible(&mut count, side);
            counts.push(
                count
                    .build()
                    .fetch_one(&mut *db)
                    .await?
                    .try_get::<i64, _>("total")?,
            );
            let mut sql = QueryBuilder::<MySql>::new(
                "SELECT memory_id, content, memory_type, trust_tier
                 FROM inline_memory_records WHERE",
            );
            visible(&mut sql, side);
            sql.push(" AND memory_id NOT IN (SELECT memory_id FROM inline_memory_records WHERE");
            visible(&mut sql, other);
            sql.push(") ORDER BY memory_id DESC LIMIT ")
                .push_bind(limit);
            differences.push(
                sql.build()
                    .fetch_all(&mut *db)
                    .await?
                    .iter()
                    .map(|row| {
                        Ok(json!({
                            "memory_id": row.try_get::<String, _>("memory_id")?,
                            "content": row.try_get::<String, _>("content")?,
                            "memory_type": row.try_get::<String, _>("memory_type")?,
                            "trust_tier": row.try_get::<String, _>("trust_tier")?,
                        }))
                    })
                    .collect::<Result<Vec<Value>, sqlx::Error>>()?,
            );
        }
        connection.release();
        Ok(json!({
            "snapshot_name": name,
            "snapshot_count": counts[0], "current_count": counts[1],
            "removed": differences[0], "added": differences[1],
        }))
    }

    pub(super) async fn branches(&self, owner: &str) -> Outcome<Value> {
        let mut connection = self.read_connection().await?;
        let active = active_branch(connection.connection_mut(), owner).await?;
        let rows = query(
            "SELECT name, created_at FROM inline_memory_branches
             WHERE owner_id = ? ORDER BY created_at, name",
        )
        .bind(owner)
        .fetch_all(connection.connection_mut())
        .await?;
        connection.release();
        let mut branches = vec![json!({"name": MAIN_BRANCH, "active": active == MAIN_BRANCH})];
        for row in &rows {
            let name: String = row.try_get("name")?;
            branches.push(json!({
                "active": name == active,
                "created_at": rfc3339(row.try_get("created_at")?),
                "name": name,
            }));
        }
        let listing = branches
            .iter()
            .map(|branch| {
                format!(
                    "{}{}",
                    branch["name"].as_str().unwrap_or_default(),
                    if branch["active"] == true {
                        " (active)"
                    } else {
                        ""
                    }
                )
            })
            .collect::<Vec<_>>()
            .join("\n");
        Ok(json!({"branches": branches, "result": listing}))
    }

    pub(super) async fn create_branch(&self, owner: &str, params: Params<'_>) -> Outcome<Value> {
        let name = params.required("name")?;
        if name.chars().count() > 100 || name.trim() != name {
            return Err(Failure::invalid(
                "branch name must be 1 to 100 characters without outer spaces",
            ));
        }
        if params.text("from_timestamp")?.is_some() {
            return Err(Failure::invalid(
                "inline memory branches start from main or from_snapshot, not from_timestamp",
            ));
        }
        let snapshot = params.text("from_snapshot")?;
        let mut writer = Writer::begin(self, owner).await?;
        let row = query(
            "SELECT COUNT(*) AS total, COUNT(CASE WHEN name = ? THEN 1 END) AS same_name
             FROM inline_memory_branches WHERE owner_id = ?",
        )
        .bind(name)
        .bind(owner)
        .fetch_one(&mut *writer.tx)
        .await?;
        if name == MAIN_BRANCH || row.try_get::<i64, _>("same_name")? > 0 {
            return Err(Failure::conflict(format!(
                "Branch '{name}' already exists. Choose a different name."
            )));
        }
        if row.try_get::<i64, _>("total")? >= MAX_BRANCHES {
            return Err(Failure::conflict(format!(
                "Branch limit reached ({MAX_BRANCHES})."
            )));
        }
        let base = match snapshot {
            Some(snapshot) => snapshot_revision(&mut writer.tx, owner, snapshot).await?,
            None => writer.revision - 1,
        };
        writer.restore(MAIN_BRANCH, name, base).await?;
        query(
            "INSERT INTO inline_memory_branches
             (owner_id, name, created_revision, base_revision, merged_revision, created_at)
             VALUES (?, ?, ?, ?, ?, ?)",
        )
        .bind(owner)
        .bind(name)
        .bind(writer.revision)
        .bind(base)
        .bind(base)
        .bind(now())
        .execute(&mut *writer.tx)
        .await?;
        writer.commit().await?;
        Ok(text_result(format!("Created branch '{name}'")))
    }

    pub(super) async fn checkout(&self, owner: &str, name: &str) -> Outcome<Value> {
        let mut writer = Writer::begin(self, owner).await?;
        if name != MAIN_BRANCH {
            find_branch(&mut writer.tx, owner, name).await?;
        }
        query("UPDATE inline_memory_owners SET active_branch = ? WHERE owner_id = ?")
            .bind(name)
            .bind(owner)
            .execute(&mut *writer.tx)
            .await?;
        writer.commit().await?;
        Ok(text_result(format!("Switched to branch '{name}'")))
    }

    /// Bring records created on a branch since its last merge into `main`.
    /// A correction made on the branch replaces the record it corrects;
    /// `append` skips it instead. Deletions are not merged.
    pub(super) async fn merge(
        &self,
        owner: &str,
        name: &str,
        params: Params<'_>,
    ) -> Outcome<Value> {
        let replace = match params.text("strategy")? {
            None | Some("replace" | "accept") => true,
            Some("append") => false,
            Some(_) => {
                return Err(Failure::invalid(
                    "Unsupported merge strategy. Use append, replace, or accept.",
                ));
            }
        };
        let mut writer = Writer::begin(self, owner).await?;
        let branch = find_branch(&mut writer.tx, owner, name).await?;
        let limit = MAX_MERGE_CHANGES + 1;
        let on_main = changes(&mut writer.tx, owner, MAIN_BRANCH, name, limit).await?;
        let on_branch = changes(&mut writer.tx, owner, name, MAIN_BRANCH, limit).await?;
        if on_main.len().max(on_branch.len()) as i64 > MAX_MERGE_CHANGES {
            return Err(Failure::conflict(format!(
                "Too many changes. At most {MAX_MERGE_CHANGES} can be merged."
            )));
        }
        let current: HashMap<&str, &str> = on_main
            .iter()
            .map(|change| (change.lineage_id.as_str(), change.memory_id.as_str()))
            .collect();
        let (mut incoming, mut replaced, mut skipped) = (Vec::new(), Vec::new(), 0);
        for change in on_branch
            .iter()
            .filter(|change| change.created_revision > branch.merged_revision)
        {
            match current.get(change.lineage_id.as_str()) {
                Some(_) if !replace => {
                    skipped += 1;
                    continue;
                }
                Some(previous) => replaced.push(previous.to_string()),
                None => {}
            }
            incoming.push(change.memory_id.clone());
        }
        writer.close(MAIN_BRANCH, &replaced).await?;
        writer.copy_live(name, MAIN_BRANCH, &incoming).await?;
        if skipped == 0 {
            // Skipped corrections stay eligible for a later `replace`.
            query(
                "UPDATE inline_memory_branches SET merged_revision = ?
                 WHERE owner_id = ? AND name = ?",
            )
            .bind(writer.revision)
            .bind(owner)
            .bind(name)
            .execute(&mut *writer.tx)
            .await?;
        }
        writer.commit().await?;
        Ok(text_result(format!(
            "Merged branch '{name}' into main ({} new, {} replaced, {skipped} skipped)",
            incoming.len() - replaced.len(),
            replaced.len()
        )))
    }

    pub(super) async fn diff_branch(
        &self,
        owner: &str,
        name: &str,
        params: Params<'_>,
    ) -> Outcome<Value> {
        let limit = params.integer("limit", 50)?.clamp(1, 500) as usize;
        let mut connection = self.read_connection().await?;
        let db = connection.connection_mut();
        let branch = find_branch(db, owner, name).await?;
        let on_main = changes(db, owner, MAIN_BRANCH, name, MAX_MERGE_CHANGES).await?;
        let on_branch = changes(db, owner, name, MAIN_BRANCH, MAX_MERGE_CHANGES).await?;
        connection.release();
        let by_lineage: HashMap<&str, &Change> = on_main
            .iter()
            .map(|change| (change.lineage_id.as_str(), change))
            .collect();
        let mut matched = HashSet::new();
        let mut lines = Vec::new();
        for change in &on_branch {
            let text = preview(&change.content);
            let id = &change.memory_id;
            let counterpart = by_lineage.get(change.lineage_id.as_str());
            if change.created_revision <= branch.merged_revision {
                // Main corrected or removed a record the branch inherited.
                if counterpart.is_none() {
                    lines.push(format!("[behind] {id} (removed on main): {text}"));
                }
                continue;
            }
            match counterpart {
                None => lines.push(format!("[new] {id}: {text}")),
                Some(main) => {
                    matched.insert(main.memory_id.as_str());
                    if main.created_revision <= branch.base_revision {
                        lines.push(format!("[modified] {} → {id}: {text}", main.memory_id));
                    } else {
                        lines.push(format!(
                            "[CONFLICT] {id}: branch({text}), main({})",
                            preview(&main.content)
                        ));
                    }
                }
            }
        }
        for change in on_main
            .iter()
            .filter(|change| !matched.contains(change.memory_id.as_str()))
        {
            let kind = if change.created_revision <= branch.base_revision {
                "removed"
            } else {
                "behind"
            };
            lines.push(format!(
                "[{kind}] {}: {}",
                change.memory_id,
                preview(&change.content)
            ));
        }
        if lines.is_empty() {
            return Ok(text_result(format!(
                "No changes in branch '{name}' vs main."
            )));
        }
        let total = lines.len();
        lines.truncate(limit);
        let shown = if total > limit {
            format!(" (showing {limit}/{total})")
        } else {
            String::new()
        };
        Ok(text_result(format!(
            "Diff '{name}' vs main{shown}:\n{}",
            lines.join("\n")
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_generated_safety_snapshots_may_be_evicted() {
        for name in ["pre_forget_17", "pre_update_1", "pre_governance_9"] {
            assert!(is_safety_snapshot(name));
        }
        for name in ["pre_forget_", "pre_forget_x1", "pre_release_1", "before"] {
            assert!(!is_safety_snapshot(name));
        }
    }
}
