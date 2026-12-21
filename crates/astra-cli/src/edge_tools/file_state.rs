//! File state tracking for staleness detection and content caching.
//!
//! Tracks captured content identity after each read/write/edit to prevent
//! overwriting unseen edits. Mtime is only a cache hint.

use std::collections::HashMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use astra_tools::fs_ops::file_content_sha256;
use sha2::{Digest, Sha256};

use super::ToolExecutor;

/// Maximum number of entries in the file state cache. When exceeded, the
/// least recently recorded entry is evicted.
const MAX_FILE_STATE_ENTRIES: usize = 200;

/// Shell output cannot be classified as complete until an edit checks the file.
const MAX_SHELL_OUTPUTS_PER_PATH: usize = 8;

/// Maximum size of a single file's cached content (256 KB).
/// Larger files are tracked for staleness but content is not cached.
const MAX_CACHED_FILE_BYTES: usize = 256 * 1024;

/// Maximum total size of all cached file content (8 MB).
/// When exceeded, cached content is evicted from the oldest entries first,
/// keeping metadata intact for staleness tracking.
const MAX_TOTAL_CACHED_BYTES: usize = 8 * 1024 * 1024;
/// Bound per-file pagination history. If a file has more disjoint pages than
/// this, coverage tracking stops adding new intervals rather than growing
/// memory with model-controlled requests.
const MAX_DELIVERED_LINE_RANGES: usize = 32;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct DeliveredLineRange {
    pub(super) start: u64,
    pub(super) end: u64,
}

impl DeliveredLineRange {
    fn overlaps(self, other: Self) -> bool {
        self.start <= other.end && other.start <= self.end
    }
}

/// Tracks the last-read state of a file for staleness detection and caching.
#[derive(Default)]
pub(crate) struct FileState {
    /// mtime (milliseconds) at the time of last read/write.
    mtime_ms: u128,
    recorded_order: u64,
    /// True if the last operation was a read (not a write/edit).
    /// Read-before-write validation only accepts a preceding read.
    pub(super) from_read: bool,
    /// Whether the current content identity is known in full.  This is
    /// monotonic across partial reads of the same bytes: a range read must not
    /// erase authority established by a complete read or content-bearing
    /// write.  A changed digest clears it, so a partial view of a new file
    /// cannot be used to authorize an overwrite.
    pub(super) full_content_known: bool,
    /// Bounded union of source line intervals actually returned for the
    /// current content digest. Partial/truncated lines are never included.
    pub(super) delivered_line_ranges: Vec<DeliveredLineRange>,
    /// Cached full file content. Stored on reads/writes when the full content
    /// is available and fits within `MAX_CACHED_FILE_BYTES`. Serves subsequent
    /// reads without disk I/O when mtime is unchanged. Cached bytes are still
    /// returned to the caller; cache state never implies prompt visibility.
    pub(super) cached_content: Option<String>,
    /// Digest of the bytes on disk when this state was recorded. Metadata is
    /// only a fast hint: filesystems and external tools can preserve or
    /// coarsen mtimes, so content identity is the correctness boundary.
    pub(super) content_sha256: Option<[u8; 32]>,
    /// Unverified output for a single inferred shell path. Only a later
    /// exact byte match can establish freshness, never overwrite authority.
    shell_outputs: Vec<ShellOutput>,
}

#[derive(PartialEq, Eq)]
struct ShellOutput {
    digest: [u8; 32],
    // The map key uses the pinned working directory. Preserve the requested
    // spelling too, without charging a second cache entry for the same read.
    alias: Option<PathBuf>,
}

// File mtimes can tie, predate the session, or be absent for shell output.
fn next_recorded_order() -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

fn content_sha256(content: &[u8]) -> [u8; 32] {
    Sha256::digest(content).into()
}

fn insert_delivered_line_range(
    ranges: &mut Vec<DeliveredLineRange>,
    mut inserted: DeliveredLineRange,
) {
    let mut index = 0;
    while index < ranges.len() {
        let existing = ranges[index];
        let disjoint = existing.end.saturating_add(1) < inserted.start
            || inserted.end.saturating_add(1) < existing.start;
        if disjoint {
            index += 1;
            continue;
        }
        inserted.start = inserted.start.min(existing.start);
        inserted.end = inserted.end.max(existing.end);
        ranges.remove(index);
    }
    if ranges.len() == MAX_DELIVERED_LINE_RANGES {
        return;
    }
    ranges.push(inserted);
    ranges.sort_unstable_by_key(|range| range.start);
}

impl ToolExecutor {
    // ─── File state helpers ──────────────────────────────────────────────────

    fn project_root_aliases(&self) -> Vec<PathBuf> {
        let root = self.effective_project_root();
        let mut aliases = vec![root.clone()];
        if let Ok(canonical) = root.canonicalize()
            && !aliases.iter().any(|existing| existing == &canonical)
        {
            aliases.push(canonical);
        }
        aliases
    }

    pub(super) fn file_state_key(&self, path: &Path) -> PathBuf {
        if let Ok(canonical) = path.canonicalize() {
            return canonical;
        }
        let root = self.effective_project_root();
        if let Ok(canonical_root) = root.canonicalize() {
            if let Ok(rel) = path.strip_prefix(&root) {
                return canonical_root.join(rel);
            }
            if let Ok(rel) = path.strip_prefix(&canonical_root) {
                return canonical_root.join(rel);
            }
        }
        path.to_path_buf()
    }

    pub(super) fn prefer_project_root_alias(&self, path: &Path) -> PathBuf {
        let root = self.effective_project_root();
        if let Ok(rel) = path.strip_prefix(&root) {
            return if rel.as_os_str().is_empty() {
                root.clone()
            } else {
                root.join(rel)
            };
        }
        if let Ok(canonical_root) = root.canonicalize()
            && let Ok(rel) = path.strip_prefix(&canonical_root)
        {
            return if rel.as_os_str().is_empty() {
                root.clone()
            } else {
                root.join(rel)
            };
        }
        path.to_path_buf()
    }

    pub(super) fn project_relative_display(&self, path: &Path) -> String {
        self.prefer_project_root_alias(path)
            .strip_prefix(self.effective_project_root())
            .unwrap_or(path)
            .display()
            .to_string()
    }

    pub(super) fn is_within_project_root(&self, path: &Path) -> bool {
        self.project_root_aliases()
            .iter()
            .any(|root| path.starts_with(root))
    }

    pub(super) fn is_within_sandbox_boundary(&self, path: &Path) -> bool {
        let guard = self
            .sandbox_policy
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match guard.as_ref() {
            Some(policy) => {
                let mut policy = policy.clone();
                policy.project_root = self.effective_project_root();
                policy.is_path_allowed(path)
            }
            None => true,
        }
    }

    /// Get the mtime of a file in milliseconds. Returns 0 on error.
    pub(super) fn file_mtime_ms(path: &Path) -> u128 {
        fs::metadata(path)
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| d.as_millis())
            .unwrap_or(0)
    }

    #[cfg(test)]
    fn record_read(&self, path: &Path, is_partial: bool) {
        self.record_read_impl(
            path,
            is_partial,
            file_content_sha256(path).unwrap(),
            None,
            None,
        );
    }

    pub(super) fn record_read_bytes(&self, path: &Path, bytes: &[u8]) {
        self.record_read_impl(path, false, content_sha256(bytes), None, None);
    }

    /// Shell completion must not reopen paths or resolve aliases. Store only
    /// the returned bytes' digest under the spelling from the command.
    pub(super) fn record_shell_output(&self, path: PathBuf, requested: PathBuf, output: &str) {
        let digest = content_sha256(output.as_bytes());
        if let Ok(mut state) = self.file_state.lock() {
            let alias = (requested != path).then_some(requested);
            let entry = state.entry(path).or_default();
            let output = ShellOutput { digest, alias };
            // Keep alias and digest paired. A later partial view must not
            // replace unrelated evidence or lend its digest to another alias.
            entry.shell_outputs.retain(|previous| previous != &output);
            entry.shell_outputs.truncate(MAX_SHELL_OUTPUTS_PER_PATH - 1);
            entry.shell_outputs.insert(0, output);
            entry.recorded_order = next_recorded_order();
            enforce_limits(&mut state);
        }
    }

    /// Record file state after a read, caching the full file content for
    /// subsequent reads without disk I/O. Content is only cached if it fits
    /// within the per-file size limit (`MAX_CACHED_FILE_BYTES`).
    pub(super) fn record_read_cached(&self, path: &Path, is_partial: bool, content: String) {
        self.record_read_with_delivery_range_cached(path, is_partial, content, None);
    }

    /// Record a ranged read and return whether any successfully delivered
    /// source line overlapped an earlier delivered interval for the same file
    /// content. Disjoint pages therefore do not trigger a redundant-read
    /// warning.
    pub(super) fn record_read_with_delivery_range_cached(
        &self,
        path: &Path,
        is_partial: bool,
        content: String,
        delivered_range: Option<DeliveredLineRange>,
    ) -> bool {
        self.record_read_impl(
            path,
            is_partial,
            content_sha256(content.as_bytes()),
            Some(content),
            delivered_range,
        )
    }

    fn record_read_impl(
        &self,
        path: &Path,
        is_partial: bool,
        digest: [u8; 32],
        content: Option<String>,
        delivered_range: Option<DeliveredLineRange>,
    ) -> bool {
        let ts = Self::file_mtime_ms(path);
        // Bind evidence to the captured bytes, never a later read of the path.
        let content_sha256 = Some(digest);
        let cached_content = content.filter(|c| c.len() <= MAX_CACHED_FILE_BYTES);
        let key = self.file_state_key(path);
        let mut overlapped = false;
        if let Ok(mut state) = self.file_state.lock() {
            let prev = state.get(&key);
            let same_content =
                prev.is_some_and(|previous| previous.content_sha256 == content_sha256);
            let mut delivered_line_ranges = if same_content {
                prev.map(|previous| previous.delivered_line_ranges.clone())
                    .unwrap_or_default()
            } else {
                Vec::new()
            };
            // Capturing the full preimage establishes edit freshness, not
            // numbered-line delivery. Only the renderer knows which complete
            // source lines survived its outline, redaction and output budget.
            if let Some(delivered_range) =
                delivered_range.filter(|range| range.start > 0 && range.end >= range.start)
            {
                overlapped = same_content
                    && delivered_line_ranges
                        .iter()
                        .any(|previous| previous.overlaps(delivered_range));
                insert_delivered_line_range(&mut delivered_line_ranges, delivered_range);
            }
            let full_content_known = !is_partial
                || (same_content && prev.is_some_and(|previous| previous.full_content_known));
            state.insert(
                key,
                FileState {
                    mtime_ms: ts,
                    recorded_order: next_recorded_order(),
                    from_read: true,
                    full_content_known,
                    delivered_line_ranges,
                    cached_content,
                    content_sha256,
                    shell_outputs: Vec::new(),
                },
            );
            enforce_limits(&mut state);
        }
        overlapped
    }

    fn record_write_impl(&self, path: &Path, content: Option<&str>, complete: bool) {
        let workspace_root = self.effective_project_root();
        match content {
            Some(text) => {
                self.passive_lsp
                    .sync_after_write_with_content(&workspace_root, path, text)
            }
            None => self.passive_lsp.sync_after_write(&workspace_root, path),
        }
        let ts = Self::file_mtime_ms(path);
        let content_sha256 = content
            .map(|content| content_sha256(content.as_bytes()))
            .or_else(|| file_content_sha256(path).ok());
        let cached_content = content
            .filter(|c| c.len() <= MAX_CACHED_FILE_BYTES)
            .map(String::from);
        let key = self.file_state_key(path);
        if let Ok(mut state) = self.file_state.lock() {
            state.insert(
                key,
                FileState {
                    mtime_ms: ts,
                    recorded_order: next_recorded_order(),
                    from_read: false,
                    full_content_known: complete && content_sha256.is_some(),
                    delivered_line_ranges: Vec::new(),
                    cached_content,
                    content_sha256,
                    shell_outputs: Vec::new(),
                },
            );
            enforce_limits(&mut state);
        }
    }

    /// Record file state after a write/edit when only the path is known.
    /// Uses from_read=false so a write does not masquerade as read evidence.
    pub(super) fn record_write(&self, path: &Path) {
        self.record_write_impl(path, None, false);
    }

    /// Record file state after a write/edit when the new content is already known.
    pub(super) fn record_write_with_content(&self, path: &Path, content: &str, complete: bool) {
        self.record_write_impl(path, Some(content), complete);
    }

    pub(super) fn read_before_edit_hint(&self, rel: &str, bytes: u64) -> String {
        // The automatic outline samples a prefix. It cannot establish a
        // full-file digest, and repeating the same read cannot fix that.
        if bytes > self.scaled_output_limit() as u64 {
            return format!(
                "Action required: use read_file on \"{rel}\" with start_line and end_line for the target lines. \
                 Use str_replace or multi_edit with the exact old_str from that range."
            );
        }
        format!(
            "Action required: a full overwrite requires complete output from read_file(\"{rel}\") without start_line/end_line. \
             For partial output, read the target range and use str_replace or multi_edit with the exact old_str."
        )
    }

    /// Check if a file has been modified since we last read/wrote it.
    /// Returns Err(message) if stale, unread, or unverifiable. Only an actual
    /// missing target may proceed without tracked content identity.
    ///
    /// The error message includes the concrete file path and the exact tool call
    /// the model should make next, so the LLM can act without extra reasoning.
    pub(super) fn check_staleness(&self, path: &Path) -> Result<(), String> {
        self.check_staleness_for(path, path)
    }

    pub(super) fn check_staleness_for(&self, path: &Path, spelling: &Path) -> Result<(), String> {
        let rel = self.project_relative_display(path);
        let bytes = match fs::metadata(path) {
            Ok(meta) => meta.len(),
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(error) => {
                return Err(format!(
                    "Cannot inspect file '{rel}' before editing: {error}"
                ));
            }
        };
        let current_sha256 = file_content_sha256(path)
            .map_err(|error| format!("Cannot read file '{rel}' before editing: {error}"))?;
        let key = self.file_state_key(path);
        let state = self
            .file_state
            .lock()
            .map_err(|_| format!("Cannot validate file state for '{rel}' before editing"))?;
        let canonical = state.get(&key);
        let observed = canonical.and_then(|file| file.content_sha256);
        let shell_matches = |file: &FileState| {
            file.shell_outputs
                .iter()
                .any(|output| output.digest == current_sha256)
        };
        // Only scan the bounded cache for a requested cwd alias after both
        // direct lookups miss. Never resolve cached paths on the filesystem.
        if observed == Some(current_sha256)
            || canonical.is_some_and(shell_matches)
            || (spelling != key && state.get(spelling).is_some_and(shell_matches))
            || state.values().any(|file| {
                file.shell_outputs.iter().any(|output| {
                    output.digest == current_sha256 && output.alias.as_deref() == Some(spelling)
                })
            })
        {
            return Ok(());
        }
        let reason = match observed {
            Some(_) => "File has been modified since last read (by user or linter).",
            None => "File exists but has not been read yet.",
        };
        drop(state);
        Err(format!(
            "{reason}\n{}",
            self.read_before_edit_hint(&rel, bytes)
        ))
    }

    pub(super) fn complete_content_digest(&self, path: &Path) -> Option<[u8; 32]> {
        let key = self.file_state_key(path);
        let state = self.file_state.lock().ok()?;
        state
            .get(&key)
            .filter(|entry| entry.full_content_known)?
            .content_sha256
    }

    /// Try to retrieve cached file content. Returns `Some(content)` if:
    /// - The file was previously read or written with content caching
    /// - The content was small enough to be cached
    /// - Both file mtime and content digest still match
    ///
    /// A cache miss does not hash the file. A possible hit still reads its bytes
    /// to verify content identity, including same-mtime external edits.
    pub(super) fn get_cached_content(&self, path: &Path) -> Option<String> {
        let current_ts = Self::file_mtime_ms(path);
        if current_ts == 0 {
            return None;
        }
        let key = self.file_state_key(path);
        let (expected_sha256, content) = {
            let state = self.file_state.lock().ok()?;
            let entry = state.get(&key)?;
            if entry.mtime_ms != current_ts {
                return None;
            }
            (entry.content_sha256?, entry.cached_content.clone()?)
        };
        (file_content_sha256(path).ok()? == expected_sha256).then_some(content)
    }

    /// Clear staleness and content-cache state after a workspace baseline reset.
    pub fn clear_file_state(&self) {
        if let Ok(mut state) = self.file_state.lock() {
            state.clear();
        }
    }

    /// Remove a single file from state tracking (call after delete).
    pub(super) fn remove_file_state(&self, path: &Path) {
        let key = self.file_state_key(path);
        if let Ok(mut state) = self.file_state.lock() {
            state.remove(path);
            state.remove(&key);
        }
    }

    /// Return recently-read file paths sorted by recency (most recent first).
    /// Used for post-compact file restoration — re-inject the N most recently
    /// accessed files so the LLM retains working context after compaction.
    pub fn recently_read_files(&self, max: usize) -> Vec<PathBuf> {
        if let Ok(state) = self.file_state.lock() {
            let mut entries: Vec<_> = state.iter().filter(|(_, fs)| fs.from_read).collect();
            entries.sort_by_key(|x| std::cmp::Reverse(x.1.recorded_order));
            entries
                .into_iter()
                .take(max)
                .map(|(p, _)| p.clone())
                .collect()
        } else {
            Vec::new()
        }
    }
}

/// Enforce file state cache limits: LRU eviction for entry count, then
/// content budget eviction (drop cached content from oldest entries first).
fn enforce_limits(state: &mut HashMap<PathBuf, FileState>) {
    // LRU eviction for entry count
    if state.len() > MAX_FILE_STATE_ENTRIES {
        if let Some(oldest_key) = state
            .iter()
            .min_by_key(|(_, fs)| fs.recorded_order)
            .map(|(k, _)| k.clone())
        {
            state.remove(&oldest_key);
        }
    }

    // Content budget eviction: drop cached content from oldest entries
    let total: usize = state
        .values()
        .filter_map(|fs| fs.cached_content.as_ref().map(String::len))
        .sum();
    if total <= MAX_TOTAL_CACHED_BYTES {
        return;
    }

    let mut entries_with_content: Vec<_> = state
        .iter()
        .filter(|(_, fs)| fs.cached_content.is_some())
        .map(|(k, fs)| (k.clone(), fs.recorded_order))
        .collect();
    entries_with_content.sort_by_key(|(_, ts)| *ts);

    let mut to_free = total - MAX_TOTAL_CACHED_BYTES;
    for (key, _) in entries_with_content {
        if to_free == 0 {
            break;
        }
        if let Some(fs) = state.get_mut(&key) {
            if let Some(content) = fs.cached_content.take() {
                to_free = to_free.saturating_sub(content.len());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::DeliveredLineRange;
    use crate::lock_recovery::LockRecovery;

    async fn check_shell_batch_preview(executor: &super::ToolExecutor, cwd: &str, target: &str) {
        use serde_json::json;
        let spelling = std::path::Path::new(cwd).join(target);
        let read = executor
            .execute_with_metadata(
                "bash",
                &json!({"command":format!("cat {target}"), "workdir":cwd}),
            )
            .await;
        assert!(
            !read.is_error && read.output.contains("original"),
            "{spelling:?}: {}",
            read.output
        );
        assert_batch_preview(executor, &spelling).await;
    }

    async fn assert_batch_preview(executor: &super::ToolExecutor, spelling: &std::path::Path) {
        use serde_json::json;
        for args in [
            json!({"path":spelling,"edits":[{"old_str":"original","new_str":"updated"}],"dry_run":true}),
            json!({"edits":[{"path":spelling,"old_str":"original","new_str":"updated"}],"dry_run":true}),
        ] {
            let result = executor.execute_with_metadata("str_replace", &args).await;
            assert!(!result.is_error, "{args}: {}", result.output);
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn shell_batch_preview_keeps_authorized_spelling_after_resolution() {
        use std::os::unix::fs::symlink;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        std::fs::create_dir_all(root.join("real/nested")).unwrap();
        std::fs::write(root.join("real/file"), "original\n").unwrap();
        std::fs::write(root.join("file"), "unrelated\n").unwrap();
        symlink("real/file", root.join("link")).unwrap();
        symlink("real/nested", root.join("sub")).unwrap();
        symlink("real", root.join("alias")).unwrap();
        symlink("file", root.join("real/link")).unwrap();
        for (cwd, target) in [
            (".", "real/file"),
            (".", "link"),
            (".", "sub/../file"),
            ("real", "link"),
            ("alias", "file"),
            ("alias", "link"),
        ] {
            let spelling = std::path::Path::new(cwd).join(target);
            let executor = super::ToolExecutor::new(&root);
            *executor.sandbox_policy.write().unwrap() = Some(
                astra_runtime::tool_sandbox::SandboxPolicy::for_project(&root),
            );
            check_shell_batch_preview(&executor, cwd, target).await;
            assert_eq!(executor.file_state.lock_recover().len(), 1);
            assert_eq!(
                std::fs::read_to_string(root.join("real/file")).unwrap(),
                "original\n"
            );
            assert_eq!(
                std::fs::read_to_string(root.join("file")).unwrap(),
                "unrelated\n"
            );
            std::fs::write(root.join("real/file"), "original\nchanged\n").unwrap();
            let preview = executor.execute_with_metadata("str_replace", &serde_json::json!({
                "path": spelling, "edits":[{"old_str":"original","new_str":"updated"}],"dry_run":true
            })).await;
            assert!(
                preview.is_error,
                "stale shell evidence accepted for {spelling:?}"
            );
            std::fs::write(root.join("real/file"), "original\n").unwrap();
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn rereading_from_real_directory_retains_the_previous_alias() {
        use std::os::unix::fs::symlink;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        std::fs::create_dir(root.join("real")).unwrap();
        std::fs::write(root.join("real/file"), "original\n").unwrap();
        symlink("real", root.join("alias")).unwrap();
        symlink("file", root.join("real/link")).unwrap();
        let executor = super::ToolExecutor::new(&root);
        check_shell_batch_preview(&executor, "alias", "link").await;
        check_shell_batch_preview(&executor, "real", "link").await;
        assert_batch_preview(&executor, std::path::Path::new("alias/link")).await;
    }

    #[tokio::test]
    async fn partial_shell_output_preserves_prior_matching_evidence() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let executor = super::ToolExecutor::new(&root);
        let path = root.join("file");
        std::fs::write(&path, "original\nsecond line\n").unwrap();
        check_shell_batch_preview(&executor, ".", "file").await;
        let result = executor
            .execute_with_metadata("bash", &serde_json::json!({"command":"head -n 1 file"}))
            .await;
        assert!(
            !result.is_error && result.output.trim() == "original",
            "{result:?}"
        );
        assert_batch_preview(&executor, std::path::Path::new("file")).await;
        assert!(executor.complete_content_digest(&path).is_none());
        std::fs::write(&path, "original\nchanged\n").unwrap();
        assert!(executor.check_staleness(&path).is_err());
    }

    #[tokio::test]
    async fn shell_batch_preview_survives_full_file_state_cache() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let executor = super::ToolExecutor::new(&root);
        for i in 0..super::MAX_FILE_STATE_ENTRIES {
            let path = root.join(format!("cached-{i}"));
            std::fs::write(&path, "cached").unwrap();
            executor.record_read_cached(&path, false, "cached".into());
        }
        std::fs::write(root.join("file"), "original\n").unwrap();
        check_shell_batch_preview(&executor, ".", "file").await;
        let state = executor.file_state.lock_recover();
        assert_eq!(state.len(), super::MAX_FILE_STATE_ENTRIES);
        assert!(!state.contains_key(&root.join("cached-0")));
    }

    #[test]
    fn shell_output_history_bounds_distinct_pairs_and_refreshes_duplicates() {
        let dir = tempfile::tempdir().unwrap();
        let executor = super::ToolExecutor::new(dir.path());
        let path = dir.path().join("file");
        let alias = dir.path().join("alias");
        let record = |requested: &std::path::Path, output: &str| {
            executor.record_shell_output(path.clone(), requested.to_owned(), output);
        };
        record(&alias, "original");
        for i in 1..super::MAX_SHELL_OUTPUTS_PER_PATH {
            record(&path, &i.to_string());
        }
        for _ in 0..super::MAX_SHELL_OUTPUTS_PER_PATH {
            record(&alias, "original");
        }
        record(&path, "new");
        assert_eq!(
            executor.file_state.lock_recover()[&path]
                .shell_outputs
                .len(),
            super::MAX_SHELL_OUTPUTS_PER_PATH
        );
        std::fs::write(&path, "original").unwrap();
        assert!(executor.check_staleness_for(&path, &alias).is_ok());
        std::fs::write(&path, "1").unwrap();
        assert!(executor.check_staleness(&path).is_err());
        std::fs::write(&path, "2").unwrap();
        assert!(executor.check_staleness(&path).is_ok());
    }

    #[test]
    fn shell_evidence_needs_neither_a_runtime_nor_an_existing_target() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("later");
        let executor = crate::edge_tools::ToolExecutor::new(dir.path());
        executor.record_shell_output(path.clone(), path.clone(), "returned");
        std::fs::write(&path, "different").unwrap();
        assert!(executor.check_staleness(&path).is_err());
        std::fs::write(&path, "returned").unwrap();
        assert!(executor.check_staleness(&path).is_ok());
        assert!(executor.complete_content_digest(&path).is_none());

        // An unrelated preview cannot displace an explicit read.
        executor.record_read_cached(&path, false, "returned".into());
        executor.record_shell_output(path.clone(), path.clone(), "preview");
        assert!(executor.complete_content_digest(&path).is_some());
        assert!(executor.check_staleness(&path).is_ok());
    }

    // ── Shared file-state across subtask turns ───────────────────────────

    #[test]
    fn staleness_distinguishes_missing_targets_from_io_errors() {
        let dir = tempfile::tempdir().unwrap();
        let exe = crate::edge_tools::ToolExecutor::new(dir.path());
        assert!(exe.check_staleness(&dir.path().join("missing")).is_ok());

        let file = dir.path().join("file.txt");
        std::fs::write(&file, "text").unwrap();
        assert!(exe.check_staleness(&file.join("child")).is_err());
        assert!(
            exe.check_staleness(dir.path())
                .unwrap_err()
                .contains("Cannot read file")
        );
        assert_eq!(std::fs::read_to_string(&file).unwrap(), "text");
    }

    #[test]
    fn staleness_rejects_poisoned_state() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("file.txt");
        std::fs::write(&file, "text").unwrap();
        let exe = crate::edge_tools::ToolExecutor::new(dir.path());
        exe.record_read(&file, false);
        let shared = exe.shared_file_state();
        assert!(
            std::thread::spawn(move || {
                let _guard = shared.lock().unwrap();
                panic!("simulate file-state owner failure");
            })
            .join()
            .is_err()
        );
        assert!(
            exe.check_staleness(&file)
                .unwrap_err()
                .contains("Cannot validate file state")
        );
    }

    /// Simulate plan executor: two ToolExecutors sharing the same file_state.
    /// A file read in subtask 1 should allow editing in subtask 2.
    #[test]
    fn shared_file_state_read_in_turn1_edit_in_turn2() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("foo.rs");
        std::fs::write(&file, "fn main() {}").unwrap();

        // Subtask 1: create executor, read the file
        let exe1 = crate::edge_tools::ToolExecutor::new(dir.path());
        exe1.record_read(&file, false);

        // Extract shared state
        let shared = exe1.shared_file_state();

        // Subtask 2: new executor wired with shared state
        let exe2 = crate::edge_tools::ToolExecutor::new(dir.path()).with_shared_file_state(shared);

        // Edit should succeed — file was read in subtask 1
        assert!(
            exe2.check_staleness(&file).is_ok(),
            "file read in subtask 1 must be visible in subtask 2"
        );
    }

    /// Without sharing, a fresh executor rejects edits on files read by a prior executor.
    #[test]
    fn unshared_file_state_rejects_edit_across_turns() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("bar.rs");
        std::fs::write(&file, "fn main() {}").unwrap();

        let exe1 = crate::edge_tools::ToolExecutor::new(dir.path());
        exe1.record_read(&file, false);

        // Fresh executor without sharing — should reject
        let exe2 = crate::edge_tools::ToolExecutor::new(dir.path());
        assert!(
            exe2.check_staleness(&file).is_err(),
            "fresh executor must reject edit on unread file"
        );
    }

    /// Write in subtask 1 should register the file so subtask 2 can edit it.
    #[test]
    fn shared_file_state_write_in_turn1_edit_in_turn2() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("new.rs");
        std::fs::write(&file, "// created").unwrap();

        let exe1 = crate::edge_tools::ToolExecutor::new(dir.path());
        exe1.record_write(&file);

        let shared = exe1.shared_file_state();
        let exe2 = crate::edge_tools::ToolExecutor::new(dir.path()).with_shared_file_state(shared);

        assert!(
            exe2.check_staleness(&file).is_ok(),
            "file written in subtask 1 must be editable in subtask 2"
        );
    }

    /// External modification between subtasks should be detected even with shared state.
    #[test]
    fn shared_file_state_detects_external_modification() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("mod.rs");
        std::fs::write(&file, "v1").unwrap();

        let exe1 = crate::edge_tools::ToolExecutor::new(dir.path());
        exe1.record_read(&file, false);

        // Simulate external modification (user edit, linter, etc.)
        std::thread::sleep(std::time::Duration::from_millis(10));
        std::fs::write(&file, "v2").unwrap();

        let shared = exe1.shared_file_state();
        let exe2 = crate::edge_tools::ToolExecutor::new(dir.path()).with_shared_file_state(shared);

        assert!(
            exe2.check_staleness(&file).is_err(),
            "externally modified file must be rejected even with shared state"
        );
    }

    #[test]
    fn cached_file_bytes_remain_available_while_mtime_is_unchanged() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("cached.rs");
        std::fs::write(&file, "fn cached() {}\n").unwrap();

        let exe = crate::edge_tools::ToolExecutor::new(dir.path());
        exe.record_read_cached(&file, false, "fn cached() {}\n".to_string());

        assert_eq!(
            exe.get_cached_content(&file).as_deref(),
            Some("fn cached() {}\n")
        );
    }

    #[test]
    fn captured_preimage_does_not_imply_numbered_line_delivery() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sample.txt");
        let content = "first\nsecond\n";
        std::fs::write(&path, content).unwrap();
        let executor = crate::edge_tools::ToolExecutor::new(dir.path());
        executor.record_read_cached(&path, false, content.into());
        let key = executor.file_state_key(&path);
        {
            let state = executor.file_state.lock().unwrap();
            assert!(
                state[&key].full_content_known,
                "freshness authority is preserved"
            );
            assert!(state[&key].delivered_line_ranges.is_empty());
        }
        assert!(!executor.record_read_with_delivery_range_cached(
            &path,
            true,
            content.into(),
            Some(DeliveredLineRange { start: 1, end: 1 })
        ));
        assert!(executor.record_read_with_delivery_range_cached(
            &path,
            true,
            content.into(),
            Some(DeliveredLineRange { start: 1, end: 1 })
        ));
    }

    #[test]
    fn delivered_line_coverage_is_bounded_and_resets_when_content_changes() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("paged.txt");
        let original = (1..=200)
            .map(|line| format!("line {line}\n"))
            .collect::<String>();
        std::fs::write(&file, &original).unwrap();
        let exe = crate::edge_tools::ToolExecutor::new(dir.path());

        for (start, end) in [(1, 76), (77, 145), (146, 186)] {
            assert!(!exe.record_read_with_delivery_range_cached(
                &file,
                true,
                original.clone(),
                Some(DeliveredLineRange { start, end }),
            ));
        }
        assert!(exe.record_read_with_delivery_range_cached(
            &file,
            true,
            original.clone(),
            Some(DeliveredLineRange {
                start: 180,
                end: 190
            }),
        ));

        let key = exe.file_state_key(&file);
        assert_eq!(
            exe.file_state
                .lock_recover()
                .get(&key)
                .unwrap()
                .delivered_line_ranges,
            vec![DeliveredLineRange { start: 1, end: 190 }],
            "overlapping intervals should coalesce instead of accumulating"
        );

        let changed = "new version\nsecond line\n".to_string();
        std::fs::write(&file, &changed).unwrap();
        assert!(!exe.record_read_with_delivery_range_cached(
            &file,
            true,
            changed,
            Some(DeliveredLineRange { start: 1, end: 2 }),
        ));
        assert_eq!(
            exe.file_state
                .lock_recover()
                .get(&key)
                .unwrap()
                .delivered_line_ranges,
            vec![DeliveredLineRange { start: 1, end: 2 }],
            "old line coverage must not carry across a new content digest"
        );
    }

    #[test]
    fn cached_file_bytes_are_rejected_when_content_changes_without_mtime_change() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("cached.rs");
        std::fs::write(&file, "old bytes\n").unwrap();

        let exe = crate::edge_tools::ToolExecutor::new(dir.path());
        exe.record_read_cached(&file, false, "old bytes\n".to_string());
        let original_mtime = std::fs::metadata(&file).unwrap().modified().unwrap();

        std::fs::write(&file, "new bytes\n").unwrap();
        std::fs::File::options()
            .write(true)
            .open(&file)
            .and_then(|file| file.set_modified(original_mtime))
            .unwrap();

        assert_eq!(
            crate::edge_tools::ToolExecutor::file_mtime_ms(&file),
            exe.file_state
                .lock_recover()
                .get(&exe.file_state_key(&file))
                .unwrap()
                .mtime_ms,
            "test setup must keep the metadata identity unchanged"
        );
        assert!(
            exe.get_cached_content(&file).is_none(),
            "content identity, not mtime alone, must guard replay"
        );
        assert!(
            exe.check_staleness(&file).is_err(),
            "read-before-write evidence must also reject same-mtime external edits"
        );
    }

    #[test]
    fn record_write_replaces_prior_read_state() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("write.rs");
        std::fs::write(&file, "fn before() {}\n").unwrap();

        let exe = crate::edge_tools::ToolExecutor::new(dir.path());
        let key = exe.file_state_key(&file);

        exe.record_read(&file, false);
        exe.record_write(&file);

        let state = exe.file_state.lock_recover();
        let fs = state.get(&key).unwrap();
        assert!(!fs.from_read);
    }

    #[test]
    fn partial_read_does_not_erase_complete_content_authority() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("large.txt");
        std::fs::write(&file, "complete bytes\nsecond line\n").unwrap();

        let exe = crate::edge_tools::ToolExecutor::new(dir.path());
        exe.record_write_with_content(&file, "complete bytes\nsecond line\n", true);
        exe.record_read_cached(&file, true, "complete bytes\nsecond line\n".to_string());

        assert!(exe.complete_content_digest(&file).is_some());
        assert!(exe.check_staleness(&file).is_ok());
    }

    #[test]
    fn initial_partial_read_never_authorizes_full_overwrite() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("large.txt");
        std::fs::write(&file, "complete bytes\nsecond line\n").unwrap();

        let exe = crate::edge_tools::ToolExecutor::new(dir.path());
        exe.record_read_cached(&file, true, "complete bytes\nsecond line\n".to_string());

        assert!(exe.complete_content_digest(&file).is_none());
        assert!(exe.check_staleness(&file).is_ok());
    }

    #[test]
    fn changed_content_clears_complete_authority_even_after_partial_read() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("large.txt");
        std::fs::write(&file, "v1\nrest\n").unwrap();

        let exe = crate::edge_tools::ToolExecutor::new(dir.path());
        exe.record_read(&file, false);
        std::fs::write(&file, "v2\nrest\n").unwrap();
        exe.record_read_cached(&file, true, "v2\nrest\n".to_string());

        assert!(exe.complete_content_digest(&file).is_none());
        assert!(exe.check_staleness(&file).is_ok());
    }

    #[test]
    fn captured_read_snapshot_wins_over_later_disk_change() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("race.txt");
        std::fs::write(&file, "version one\n").unwrap();

        let exe = crate::edge_tools::ToolExecutor::new(dir.path());
        // The owner captured v1, then another writer changed the path before
        // the read record was committed.  The stale v1 authority must not
        // silently follow the new bytes on disk.
        std::fs::write(&file, "version two\n").unwrap();
        exe.record_read_cached(&file, false, "version one\n".to_string());

        assert!(
            exe.check_staleness(&file).is_err(),
            "a read snapshot must be invalidated by a later disk write"
        );
    }
}
