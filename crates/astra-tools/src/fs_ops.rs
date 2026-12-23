//! File operations: read, write, str_replace, delete, list_dir.
//!
//! All operations are sandboxed to a workspace root directory. Path traversal
//! via `..` is normalized before the boundary check to prevent escapes.

use std::borrow::Cow;
use std::collections::HashSet;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use base64::Engine;
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

use crate::code_intel;
use crate::fuzzy_replacer::{
    fuzzy_find_replacement, normalize_ws, preserve_quote_style, quote_normalized_match_count,
};
use crate::{ToolResult, per_tool_output_limit};

const READ_FILE_SIZE_LIMIT: usize = 80 * 1024;
/// Maximum source bytes for text reads and whole-file symbol extraction.
const TEXT_FILE_INPUT_LIMIT: usize = 10 * 1024 * 1024;
const PATH_CANDIDATE_ENTRY_LIMIT: usize = 20_000;
const PATH_CANDIDATE_TIMEOUT: Duration = Duration::from_secs(2);

/// Format file size in MB with one decimal place, avoiding integer division truncation.
fn format_file_size_mb(size_bytes: u64) -> String {
    format!("{:.1} MB", size_bytes as f64 / (1024.0 * 1024.0))
}
const IMAGE_READ_SIZE_LIMIT: u64 = 10 * 1024 * 1024;
const IMAGE_EXTS: &[&str] = &["png", "jpg", "jpeg", "gif", "bmp", "webp"];
const BINARY_EXTS: &[&str] = &[
    "svg", "pdf", "zip", "gz", "tar", "bz2", "xz", "7z", "rar", "exe", "dll", "so", "dylib", "o",
    "a", "lib", "wasm", "class", "pyc", "pyo", "mp3", "mp4", "avi", "mov", "wav", "flac", "ogg",
    "ttf", "otf", "woff", "woff2", "eot", "sqlite", "db", "mdb", "ico",
];

const READ_FILE_ALLOWED_FIELDS: &[&str] = &[
    "path",
    "start_line",
    "end_line",
    "outline",
    // System-level field injected by headless tool pipeline for idempotency
    // and work-surface deduplication.
    "_tool_call_id",
];

/// Mark only validation failures that are known to happen before any file
/// mutation. Unknown I/O/commit failures remain untyped and conservative.
fn caller_correctable_no_effect(
    message: String,
    action: astra_core::ToolRecoveryAction,
) -> ToolResult {
    ToolResult::error(message).with_failure_evidence(astra_core::ToolFailureEvidence::new(
        astra_core::ErrorKind::ToolInvalidArgs,
        astra_core::ToolFailureCause::InvalidArguments,
        false,
        vec![action],
    ))
}
const READ_FILE_VISIBLE_FIELDS: &[&str] = &["path", "start_line", "end_line", "outline"];

pub fn validate_read_file_args(args: &Value) -> Result<(), String> {
    let Some(object) = args.as_object() else {
        return Err(
            "Error: read_file arguments must be a JSON object with required field `path`."
                .to_string(),
        );
    };
    for key in object.keys() {
        if !READ_FILE_ALLOWED_FIELDS.contains(&key.as_str()) {
            let hint = read_file_unknown_field_hint(key);
            return Err(format!(
                "Error: unknown field `{key}` for read_file. Valid fields: {}. Required: path.{}",
                READ_FILE_VISIBLE_FIELDS.join(", "),
                hint
            ));
        }
    }
    match object.get("path") {
        Some(Value::String(path)) if !path.trim().is_empty() => Ok(()),
        Some(_) => Err(
            "Error: field `path` for read_file must be a non-empty string. Valid fields: path, start_line, end_line, outline."
                .to_string(),
        ),
        None => Err(
            "Error: missing required field `path` for read_file. Valid fields: path, start_line, end_line, outline."
                .to_string(),
        ),
    }?;
    validate_read_file_line_arg(object, "start_line")?;
    validate_read_file_line_arg(object, "end_line")?;
    if let Some(value) = object.get("outline")
        && !value.is_boolean()
    {
        return Err(
            "Error: field `outline` for read_file must be a boolean. Valid fields: path, start_line, end_line, outline."
                .to_string(),
        );
    }
    Ok(())
}

fn read_file_unknown_field_hint(key: &str) -> &'static str {
    match key {
        "file" | "filename" => " Use `path` for the file path.",
        "offset" | "limit" | "length" | "count" => {
            " `read_file` uses an inclusive `start_line` + `end_line` range; omit `end_line` to read from `start_line` through the end of the file."
        }
        _ => "",
    }
}

fn validate_read_file_line_arg(
    object: &serde_json::Map<String, Value>,
    field: &str,
) -> Result<(), String> {
    let Some(value) = object.get(field) else {
        return Ok(());
    };
    match value.as_u64() {
        Some(value) if value > 0 => Ok(()),
        _ => Err(format!(
            "Error: field `{field}` for read_file must be a positive integer. Valid fields: path, start_line, end_line, outline. Omit `end_line` to read through the end of the file."
        )),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadLineRange {
    pub start_line: usize,
    pub end_line: usize,
}

pub fn normalize_read_file_line_range(
    start_line: Option<usize>,
    end_line: Option<usize>,
    total_lines: usize,
) -> Result<Option<ReadLineRange>, String> {
    if start_line.is_none() && end_line.is_none() {
        return Ok(None);
    }
    let (start_line, end_line) = astra_text_utils::line_range::ordered_bounds(start_line, end_line);
    let start_line = start_line.unwrap_or(1);
    if start_line > total_lines {
        return Err(format!(
            "Error: start_line {start_line} exceeds file length {total_lines}"
        ));
    }
    Ok(Some(ReadLineRange {
        start_line,
        end_line: end_line.unwrap_or(total_lines).min(total_lines),
    }))
}

/// Build a structured str_replace failure message.
///
/// All six `str_replace` failure paths in this module share this banner so
/// downstream matchers (hallucination tripwire, step recorder, tool result
/// semantics) can rely on a single sentinel:
/// `❌ STR_REPLACE FAILED — FILE NOT MODIFIED`.
///
/// The "old_str not found" path in `str_replace_not_found_hint` calls this
/// helper and then appends diagnostic hints (whitespace near-misses,
/// line-by-line context).
pub fn str_replace_fail(what: &str, why: &str, next: &str) -> String {
    format!("❌ STR_REPLACE FAILED — FILE NOT MODIFIED\n\nWHAT: {what}\nWHY:  {why}\nNEXT: {next}")
}

/// Anchor (`old_str`) shorter than this is considered "too short to locate a
/// large insertion uniquely without re-failing on minor whitespace drift".
const MIN_ANCHOR_BYTES_FOR_LARGE_REPLACEMENT: usize = 32;

/// Replacement (`new_str`) larger than this should go through `write_file`
/// rather than `str_replace`. Threshold chosen to absorb typical
/// section-level edits (~30-50 lines) while rejecting full-file pastes that
/// belong in `write_file`.
const MAX_REPLACEMENT_BYTES_FOR_SHORT_ANCHOR: usize = 4096;

/// Guard against the "short old_str + huge new_str" anti-pattern that
/// dominates failed edit retries: the model uses a section header (e.g.
/// `## Anti-Patterns`) as anchor and pastes a multi-KB block, so any
/// whitespace drift causes a retry that re-emits the entire payload.
///
/// Returns `None` when the edit is acceptable, otherwise a structured error
/// pointing the model toward `write_file` or a longer anchor.
pub fn check_anchor_vs_replacement_size(
    edit_label: &str,
    old_str: &str,
    new_str: &str,
    replace_all: bool,
) -> Option<String> {
    if replace_all {
        return None;
    }
    if old_str.len() >= MIN_ANCHOR_BYTES_FOR_LARGE_REPLACEMENT
        || new_str.len() <= MAX_REPLACEMENT_BYTES_FOR_SHORT_ANCHOR
    {
        return None;
    }
    Some(str_replace_fail(
        &format!(
            "{edit_label} rejected: anchor too short for replacement size (old_str {} bytes, new_str {} bytes).",
            old_str.len(),
            new_str.len(),
        ),
        "Short anchors with multi-KB replacements fail repeatedly on minor whitespace drift, and each retry re-emits the entire new_str — a pattern that wastes context and rarely succeeds.",
        &format!(
            "Either (a) extend old_str to ≥{MIN_ANCHOR_BYTES_FOR_LARGE_REPLACEMENT} bytes (typically 3+ adjacent lines including surrounding context) so the anchor uniquely locates the target, or (b) call write_file with the complete file content for full-section rewrites."
        ),
    ))
}

fn validate_str_replace_anchor(edit_label: &str, old_str: &str) -> Result<(), String> {
    if old_str.trim().is_empty() {
        return Err(str_replace_fail(
            &format!("{edit_label} rejected: old_str is empty or whitespace-only."),
            "A replacement anchor must include non-whitespace text to identify the intended edit.",
            "Re-read the target file and provide the exact current bytes around the intended edit as old_str.",
        ));
    }
    Ok(())
}

fn unique_path_variants(path: &Path) -> Vec<PathBuf> {
    let mut variants = vec![astra_sandbox::normalize_path(path)];
    if let Ok(canonical) = path.canonicalize()
        && !variants.iter().any(|existing| existing == &canonical)
    {
        variants.push(canonical);
    } else if let Ok(canonical_parent) = astra_sandbox::canonicalize_parent_and_append(path)
        && !variants
            .iter()
            .any(|existing| existing == &canonical_parent)
    {
        variants.push(canonical_parent);
    }
    variants
}

pub(crate) fn relative_to_workspace_root(workspace_root: &Path, path: &Path) -> Option<PathBuf> {
    let path_variants = unique_path_variants(path);
    let root_variants = unique_path_variants(workspace_root);

    path_variants.iter().find_map(|candidate| {
        root_variants.iter().find_map(|root| {
            candidate
                .strip_prefix(root)
                .ok()
                .map(std::path::Path::to_path_buf)
        })
    })
}

/// Default allowed paths that ALL sandbox modes include.
/// Both `SandboxConfig::standard` and `SandboxConfig::strict` allow `/tmp`
/// and the platform's resolved temp directory (e.g. macOS `/var/folders/.../T`).
fn default_allowed_paths() -> Vec<PathBuf> {
    let mut allowed = vec![PathBuf::from("/tmp")];
    let temp_dir = std::env::temp_dir();
    if !allowed.iter().any(|existing| existing == &temp_dir) {
        allowed.push(temp_dir);
    }
    allowed
}

/// Resolve a relative path against workspace_root with normalization.
///
/// Allows workspace root AND default allowed paths (`/tmp`).
/// For custom allowed paths, use [`resolve_path_sandboxed`].
pub fn resolve_path(workspace_root: &Path, relative: &str) -> Result<PathBuf, String> {
    resolve_path_sandboxed(workspace_root, relative, &default_allowed_paths())
}

/// Resolve a path with full sandbox awareness: allows workspace root
/// AND any path under `allowed_paths` (e.g., `/tmp`).
///
/// This closes the inconsistency where `bash("cat /tmp/x")` works but
/// `read_file("/tmp/x")` gets SANDBOX_DENIED. The `allowed_paths` list
/// comes from [`SandboxConfig`] and typically includes `/tmp`.
pub fn resolve_path_sandboxed(
    workspace_root: &Path,
    relative: &str,
    allowed_paths: &[PathBuf],
) -> Result<PathBuf, String> {
    let mut policy = astra_sandbox::SandboxPolicy::for_project(workspace_root);
    policy
        .set_allowed_paths(allowed_paths)
        .map_err(|error| format!("Sandbox: {error}"))?;
    astra_sandbox::validate_path(&policy, relative).map_err(|error| {
        if error.is_boundary_violation() {
            format!(
                "SANDBOX_DENIED: Path '{relative}' is outside workspace root '{}'",
                workspace_root.display()
            )
        } else {
            error.to_string()
        }
    })
}

fn path_resolution_failed(
    tool_name: &str,
    path_str: &str,
    what: &str,
    candidates: Vec<String>,
) -> ToolResult {
    let mut message = format!(
        "PATH_RESOLUTION_FAILED: {tool_name} target {what}: `{path_str}`.\nNo file operation was performed."
    );
    if !candidates.is_empty() {
        message.push_str("\ncanonical_candidates:");
        for candidate in candidates {
            message.push_str("\n- ");
            message.push_str(&candidate);
        }
    }
    if tool_name != "read_file" {
        message.push_str(
            "\nNEXT: Choose one canonical candidate explicitly, or inspect the workspace with glob/list_dir. Do not retry the stale path.",
        );
    }
    ToolResult::error(message)
}

/// Existing targets take the same direct lookup in both modes. A live invocation
/// yields during recovery scans so its transport can deliver a stop on one worker.
#[derive(Clone, Copy)]
pub enum FileDiscovery<'a> {
    Inline,
    Cooperative(Option<&'a CancellationToken>),
}

impl FileDiscovery<'_> {
    async fn yield_for_entry(self, index: usize) {
        if index.is_multiple_of(32) && matches!(self, Self::Cooperative(_)) {
            tokio::task::yield_now().await;
        }
    }

    pub fn check_cancelled(self, tool: &str) -> Result<(), ToolResult> {
        if let Self::Cooperative(Some(token)) = self
            && token.is_cancelled()
        {
            return Err(crate::cancelled_tool_result(tool, false));
        }
        Ok(())
    }
}

fn inline_lookup<T>(future: impl std::future::Future<Output = T>) -> T {
    use futures::FutureExt;
    future
        .now_or_never()
        .expect("inline file discovery does not suspend")
}

/// Best-effort suggestions for a missing read. A lookup is evidence even when
/// there are no suggestions. Never apply a candidate to the caller's request.
pub fn missing_read_candidates(workspace_root: &Path, resolved: &Path) -> Vec<String> {
    inline_lookup(read_candidates(
        workspace_root,
        resolved,
        FileDiscovery::Inline,
    ))
}

const READ_HINT_ENTRY_LIMIT: usize = 500;

async fn read_candidates(
    workspace_root: &Path,
    resolved: &Path,
    discovery: FileDiscovery<'_>,
) -> Vec<String> {
    match nearby_paths(
        workspace_root,
        resolved,
        discovery,
        std::fs::FileType::is_file,
    )
    .await
    {
        Ok(paths) => paths,
        // A renamed directory can move a file. In an existing directory, a
        // same-name file elsewhere is not evidence about the requested file.
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let Some(relative) = relative_to_workspace_root(workspace_root, resolved) else {
                return Vec::new();
            };
            workspace_file_identity_candidates(
                workspace_root,
                &relative.to_string_lossy(),
                "read_file",
                READ_HINT_ENTRY_LIMIT,
                discovery,
            )
            .await
            .unwrap_or_default()
        }
        Err(_) => Vec::new(),
    }
}

/// Inspect only siblings of an already authorized workspace path.
pub(crate) async fn nearby_paths(
    workspace_root: &Path,
    resolved: &Path,
    discovery: FileDiscovery<'_>,
    include: impl Fn(&std::fs::FileType) -> bool,
) -> std::io::Result<Vec<String>> {
    let Some(relative) = relative_to_workspace_root(workspace_root, resolved) else {
        return Ok(Vec::new());
    };
    let (Some(parent), Some(name)) = (resolved.parent(), resolved.file_name()) else {
        return Ok(Vec::new());
    };
    let entries = std::fs::read_dir(parent)?;
    let target = name.to_string_lossy().to_lowercase();
    let mut candidates = Vec::new();
    for (index, entry) in entries.take(READ_HINT_ENTRY_LIMIT).enumerate() {
        discovery.yield_for_entry(index).await;
        if matches!(discovery, FileDiscovery::Cooperative(Some(token)) if token.is_cancelled()) {
            break;
        }
        let Ok(entry) = entry else { continue };
        let name = entry.file_name();
        let candidate = name.to_string_lossy().to_lowercase();
        let prefix = target
            .chars()
            .zip(candidate.chars())
            .take_while(|(a, b)| a == b)
            .count();
        if (prefix >= 2 || target.contains(&candidate) || candidate.contains(&target))
            && entry.file_type().is_ok_and(|kind| include(&kind))
        {
            let path = relative.with_file_name(name).to_string_lossy().into_owned();
            candidates.push((std::cmp::Reverse(prefix), path));
        }
    }
    candidates.sort_unstable();
    Ok(candidates
        .into_iter()
        .take(3)
        .map(|(_, path)| path)
        .collect())
}

async fn resolve_existing_path_for_tool(
    workspace_root: &Path,
    path_str: &str,
    tool_name: &str,
    discovery: FileDiscovery<'_>,
) -> Result<PathBuf, ToolResult> {
    let path = resolve_path(workspace_root, path_str).map_err(ToolResult::error)?;
    if path.exists() {
        return Ok(path);
    }
    Err(path_resolution_failed(
        tool_name,
        path_str,
        "does not exist",
        workspace_file_identity_candidates(
            workspace_root,
            path_str,
            tool_name,
            PATH_CANDIDATE_ENTRY_LIMIT,
            discovery,
        )
        .await?,
    ))
}

async fn resolve_write_target_path(
    workspace_root: &Path,
    path_str: &str,
    tool_name: &str,
    discovery: FileDiscovery<'_>,
) -> Result<PathBuf, ToolResult> {
    let path = resolve_path(workspace_root, path_str).map_err(ToolResult::error)?;
    let Some(parent) = path.parent() else {
        return Ok(path);
    };
    if parent.exists() {
        return Ok(path);
    }
    let candidates = workspace_file_identity_candidates(
        workspace_root,
        path_str,
        tool_name,
        PATH_CANDIDATE_ENTRY_LIMIT,
        discovery,
    )
    .await?;
    if candidates.is_empty() {
        return Ok(path);
    }
    Err(path_resolution_failed(
        tool_name,
        path_str,
        "has a missing parent directory",
        candidates,
    ))
}

async fn workspace_file_identity_candidates(
    workspace_root: &Path,
    requested: &str,
    tool_name: &str,
    entry_limit: usize,
    discovery: FileDiscovery<'_>,
) -> Result<Vec<String>, ToolResult> {
    let requested_path = Path::new(requested);
    if requested_path.is_absolute() {
        return Ok(Vec::new());
    }
    let requested_components = path_identity_components(requested_path);
    if requested_components.is_empty() {
        return Ok(Vec::new());
    }

    let deadline = Instant::now() + PATH_CANDIDATE_TIMEOUT;
    let mut best_suffix_len = 0usize;
    let mut candidates = Vec::new();
    let mut pending = vec![workspace_root.to_path_buf()];
    let mut visited = 0usize;
    while let Some(dir) = pending.pop() {
        if visited > 0 && matches!(discovery, FileDiscovery::Cooperative(_)) {
            tokio::task::yield_now().await;
        }
        check_path_candidate_budget(tool_name, deadline, discovery)?;
        let Ok(entries) = std::fs::read_dir(dir) else {
            continue;
        };
        for entry in entries {
            discovery.yield_for_entry(visited).await;
            check_path_candidate_budget(tool_name, deadline, discovery)?;
            if visited >= entry_limit {
                return Err(path_candidate_budget_exhausted(tool_name));
            }
            visited += 1;
            let Ok(entry) = entry else {
                continue;
            };
            let Ok(file_type) = entry.file_type() else {
                continue;
            };
            let path = entry.path();
            if file_type.is_dir() {
                if !should_skip_path_identity_dir(&path) {
                    pending.push(path);
                }
                continue;
            }
            if !file_type.is_file() {
                continue;
            }
            let Ok(relative) = path.strip_prefix(workspace_root) else {
                continue;
            };
            let matched_len = path_identity_components(relative)
                .iter()
                .rev()
                .zip(requested_components.iter().rev())
                .take_while(|(actual, requested)| actual == requested)
                .count();
            if matched_len == 0 || matched_len < best_suffix_len {
                continue;
            }
            if matched_len > best_suffix_len {
                best_suffix_len = matched_len;
                candidates.clear();
            }
            candidates.push(relative.to_string_lossy().into_owned());
        }
    }
    check_path_candidate_budget(tool_name, deadline, discovery)?;
    candidates.sort_unstable();
    candidates.dedup();
    candidates.truncate(8);
    Ok(candidates)
}

fn check_path_candidate_budget(
    tool_name: &str,
    deadline: Instant,
    discovery: FileDiscovery<'_>,
) -> Result<(), ToolResult> {
    discovery.check_cancelled(tool_name)?;
    if Instant::now() >= deadline {
        return Err(path_candidate_budget_exhausted(tool_name));
    }
    Ok(())
}

fn path_candidate_budget_exhausted(tool_name: &str) -> ToolResult {
    ToolResult::error(format!("Error: {tool_name} reached the workspace path search limit. Inspect the intended directory with list_dir and retry with the exact path. For a new file, ensure its parent directory exists first."))
    .with_failure_evidence(astra_core::ToolFailureEvidence::new(
        astra_core::ErrorKind::ResourceLimit,
        astra_core::ToolFailureCause::ScopeTooBroad,
        false,
        vec![astra_core::ToolRecoveryAction::NarrowScope],
    ))
    .with_execution_not_started()
}

fn path_identity_components(path: &Path) -> Vec<String> {
    path.components()
        .filter_map(|component| match component {
            std::path::Component::Normal(value) => {
                value.to_str().map(std::string::ToString::to_string)
            }
            _ => None,
        })
        .collect()
}

fn should_skip_path_identity_dir(path: &Path) -> bool {
    matches!(
        path.file_name().and_then(|name| name.to_str()),
        Some(
            ".git" | ".astra" | ".direnv" | ".next" | "node_modules" | "target" | "dist" | "build"
        )
    )
}

pub const LARGE_FILE_GUIDANCE: &str = "For text or references, use grep with context_lines on this file if allowed. Read matching ranges with start_line/end_line. Use outline=true for declarations only.";

pub fn read_file(workspace_root: &Path, args: &Value) -> ToolResult {
    inline_lookup(read_file_with_discovery(
        workspace_root,
        args,
        FileDiscovery::Inline,
    ))
}

pub(crate) async fn read_file_with_discovery(
    workspace_root: &Path,
    args: &Value,
    discovery: FileDiscovery<'_>,
) -> ToolResult {
    read_file_inner(workspace_root, args, discovery)
        .await
        .with_native_recovery_model_projection()
}

async fn read_file_inner(
    workspace_root: &Path,
    args: &Value,
    discovery: FileDiscovery<'_>,
) -> ToolResult {
    if let Err(error) = validate_read_file_args(args) {
        return caller_correctable_no_effect(
            error,
            astra_core::ToolRecoveryAction::CorrectArguments,
        )
        .with_execution_not_started();
    }
    let path_str = match args.get("path").and_then(|v| v.as_str()) {
        Some(p) => p,
        None => {
            return ToolResult::error(
                "Error: missing required field `path` for read_file. Valid fields: path, start_line, end_line, outline."
                    .into(),
            );
        }
    };
    if path_str.starts_with(
        astra_services::session_artifact_store::SESSION_TOOL_RESULT_ARTIFACT_URI_PREFIX,
    ) {
        return ToolResult::error(
            crate::internal_artifacts::internal_tool_result_artifact_access_error("read_file"),
        );
    }
    let path = match resolve_path(workspace_root, path_str) {
        Ok(path) => path,
        Err(error) => return ToolResult::error(error),
    };
    if astra_services::session_artifact_store::is_local_session_tool_result(&path) {
        return ToolResult::error(
            crate::internal_artifacts::internal_tool_result_artifact_access_error("read_file"),
        );
    }
    let start_line = args
        .get("start_line")
        .and_then(Value::as_u64)
        .map(|l| l as usize);
    let end_line = args
        .get("end_line")
        .and_then(Value::as_u64)
        .map(|l| l as usize);
    let outline = args
        .get("outline")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let has_range = start_line.is_some() || end_line.is_some();

    let metadata = match std::fs::metadata(&path) {
        Ok(meta) => meta,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let candidates = read_candidates(workspace_root, &path, discovery).await;
            if let Err(cancelled) = discovery.check_cancelled("read_file") {
                return cancelled;
            }
            return path_resolution_failed("read_file", path_str, "does not exist", candidates)
                .with_failure_evidence(astra_core::ToolFailureEvidence::from_error_kind(
                    astra_core::ErrorKind::ToolNotFound,
                ));
        }
        Err(e) => return ToolResult::error(format!("Error: Cannot read file: {e}")),
    };
    if metadata.is_dir() {
        return ToolResult::error(format!(
            "Error: '{}' is a directory. Use list_dir instead.",
            path_str
        ));
    }
    if !metadata.is_file() {
        return ToolResult::error(format!(
            "Error: refusing to read special file '{}'. Use bash with an appropriate tool instead.",
            path_str
        ));
    }

    if let Some(ext) = path.extension().and_then(|ext| ext.to_str()) {
        let ext_lower = ext.to_ascii_lowercase();
        if IMAGE_EXTS.contains(&ext_lower.as_str()) {
            if metadata.len() > IMAGE_READ_SIZE_LIMIT {
                return ToolResult::error(format!(
                    "Error: image file too large ({}). Maximum supported: 10MB.",
                    format_file_size_mb(metadata.len())
                ));
            }
            let bytes = match read_regular_file(&path) {
                Ok(bytes) => bytes,
                Err(e) => return ToolResult::error(format!("Error reading image: {e}")),
            };
            let mime = match ext_lower.as_str() {
                "png" => "image/png",
                "jpg" | "jpeg" => "image/jpeg",
                "gif" => "image/gif",
                "bmp" => "image/bmp",
                "webp" => "image/webp",
                _ => "application/octet-stream",
            };
            let encoded = base64::engine::general_purpose::STANDARD.encode(bytes);
            let data_uri = format!("data:{mime};base64,{encoded}");
            return ToolResult::text(crate::truncate_output(
                data_uri,
                per_tool_output_limit("read_file"),
            ));
        }

        if BINARY_EXTS.contains(&ext_lower.as_str()) {
            return ToolResult::error(format!(
                "Error: refusing to read binary file (.{ext}). Use bash with appropriate tools (e.g. file, xxd, strings) for binary analysis."
            ));
        }
    }

    let bytes =
        match read_bounded_tool_file(&path, metadata.len(), TEXT_FILE_INPUT_LIMIT, "read_file") {
            Ok(bytes) => bytes,
            Err(error) => return error,
        };
    let file_size = bytes.len();
    let raw_content = utf8_lossy(bytes);
    let total_lines = raw_content.lines().count();

    // For large files without explicit range, provide a helpful preview instead of error.
    // This auto-pagination helps the agent understand file structure without manual range specification.
    if !has_range && !outline && file_size > READ_FILE_SIZE_LIMIT {
        // The hard ceiling above bounds this full source read at 10 MiB.  A
        // range-only head/tail scan is tempting, but it cannot tell whether a
        // selected body line belongs to a PEM block whose BEGIN line was
        // outside the window.  Build a line-preserving safe view first, then
        // page that view.  This keeps the security boundary independent of
        // pagination while retaining the same bounded preview contract.
        const HEAD_LINES: usize = 50;
        const TAIL_LINES: usize = 20;
        let safe_preview = astra_text_utils::credential_redaction::redact_line_window(
            &raw_content,
            1,
            total_lines,
        );
        let safe_lines = safe_preview.lines().collect::<Vec<_>>();
        let head_lines = safe_lines
            .iter()
            .take(HEAD_LINES)
            .map(|line| (*line).to_string())
            .collect::<Vec<_>>();
        let tail_lines = if total_lines > HEAD_LINES + TAIL_LINES {
            safe_lines
                .iter()
                .skip(total_lines.saturating_sub(TAIL_LINES))
                .map(|line| (*line).to_string())
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };

        let head_count = head_lines.len();
        let tail_count = tail_lines.len();
        let tail_start = if total_lines > HEAD_LINES + TAIL_LINES {
            total_lines - tail_count
        } else {
            head_count
        };

        let mut preview = String::new();
        preview.push_str(&format!(
            "# Large file preview ({} bytes, {} lines){}\n\n",
            file_size, total_lines, ""
        ));

        // Head section
        preview.push_str("## First lines (1-");
        preview.push_str(&head_count.to_string());
        preview.push_str(")\n```\n");
        for (i, line) in head_lines.iter().enumerate() {
            preview.push_str(&format!("{:4}. {}\n", i + 1, line));
        }
        preview.push_str("```\n\n");

        // Gap indicator if there's a gap
        if tail_start > head_count {
            preview.push_str(&format!(
                "... ({} lines omitted, use start_line/end_line to read specific ranges) ...\n\n",
                tail_start - head_count
            ));
        }

        // Tail section (only if there's content after head)
        if !tail_lines.is_empty() && tail_start > head_count {
            preview.push_str("## Last lines (");
            preview.push_str(&(tail_start + 1).to_string());
            preview.push('-');
            preview.push_str(&total_lines.to_string());
            preview.push_str(")\n```\n");
            for (i, line) in tail_lines.iter().enumerate() {
                preview.push_str(&format!("{:4}. {}\n", tail_start + i + 1, line));
            }
            preview.push_str("```\n\n");
        }

        // For outline, we need the full file content (only for code files)
        // Since outline uses tree-sitter, we need to read the full file anyway
        // But only do this for reasonably sized code files (< 1MB)
        if file_size < 1_000_000
            && let Some(outline_str) = outline_preview(&path, &raw_content, total_lines)
        {
            preview.push_str(&outline_str);
        }

        return ToolResult::text(bound_read_auxiliary(
            format!("{LARGE_FILE_GUIDANCE}\n{preview}"),
            astra_core::runtime_limits::DEFAULT_READ_FILE_RESULT_CHARS,
            per_tool_output_limit("read_file"),
        ));
    }

    let range = match normalize_read_file_line_range(start_line, end_line, total_lines) {
        Ok(range) => range,
        Err(message) => return ToolResult::error(message),
    };
    let max_chars = if range.is_some() {
        astra_core::runtime_limits::MAX_READ_FILE_RESULT_CHARS
    } else {
        astra_core::runtime_limits::DEFAULT_READ_FILE_RESULT_CHARS
    };
    if outline {
        return ToolResult::text(read_file_outline(
            &path,
            &raw_content,
            total_lines,
            range.as_ref(),
            astra_core::runtime_limits::read_file_presentation_limit(max_chars),
            astra_core::runtime_limits::read_file_presentation_limit(per_tool_output_limit(
                "read_file",
            )),
        ));
    }

    let (start, end) = range.map_or((0, total_lines), |range| {
        (range.start_line.saturating_sub(1), range.end_line)
    });
    if has_range && start >= end {
        return ToolResult::text(format!(
            "(empty range: start_line {} >= end_line {} or file has only {} lines)",
            start + 1,
            end,
            total_lines
        ));
    }

    let slice =
        astra_text_utils::credential_redaction::redact_line_window(&raw_content, start + 1, end);
    ToolResult::text(
        bounded_numbered_source(
            &slice,
            start + 1,
            end,
            total_lines,
            max_chars,
            per_tool_output_limit("read_file"),
        )
        .output,
    )
}

/// File tools and evidence collection must never wait for a pipe peer.
/// Preserve authorized symlinks, but reject special files before opening them
/// and verify the actual handle in case the path changed during open.
pub fn open_regular_file(path: &Path) -> std::io::Result<std::fs::File> {
    open_regular_file_with_metadata(path, &std::fs::metadata(path)?)
}

/// Workspace scans already have metadata for each entry. The handle check
/// remains mandatory even when the caller just inspected the path.
pub(crate) fn open_regular_file_with_metadata(
    path: &Path,
    metadata: &std::fs::Metadata,
) -> std::io::Result<std::fs::File> {
    fn check(meta: &std::fs::Metadata) -> std::io::Result<()> {
        if meta.is_file() {
            return Ok(());
        }
        if meta.is_dir() {
            return Err(std::io::ErrorKind::IsADirectory.into());
        }
        Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "refusing to read a special file; expected a regular file",
        ))
    }

    check(metadata)?;
    #[cfg(all(test, unix))]
    if let Some(replacement) = tests::REPLACE_BEFORE_OPEN.take() {
        std::fs::rename(replacement, path)?;
    }
    let mut options = std::fs::File::options();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK | libc::O_NOCTTY);
    }
    let file = options.open(path)?;
    check(&file.metadata()?)?;
    Ok(file)
}

pub fn read_regular_file(path: &Path) -> std::io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    open_regular_file(path)?.read_to_end(&mut bytes)?;
    Ok(bytes)
}

pub fn read_regular_text(path: &Path) -> std::io::Result<String> {
    let mut text = String::new();
    open_regular_file(path)?.read_to_string(&mut text)?;
    Ok(text)
}

pub fn read_to_string_lossy(path: &Path) -> std::io::Result<String> {
    read_regular_file(path).map(utf8_lossy)
}

fn utf8_lossy(bytes: Vec<u8>) -> String {
    String::from_utf8(bytes)
        .unwrap_or_else(|error| String::from_utf8_lossy(error.as_bytes()).into_owned())
}

fn tool_file_size_error(tool_name: &str, limit: usize) -> ToolResult {
    ToolResult::error(format!(
        "Error: file is too large for {tool_name} (maximum {limit} bytes). Search with grep or use a smaller input file."
    ))
    .with_failure_evidence(astra_core::ToolFailureEvidence::new(
        astra_core::ErrorKind::ToolInvalidArgs,
        astra_core::ToolFailureCause::InputTooLarge,
        false,
        vec![astra_core::ToolRecoveryAction::SearchBeforeRead],
    ))
}

fn read_bounded_tool_file(
    path: &Path,
    size: u64,
    limit: usize,
    tool_name: &str,
) -> Result<Vec<u8>, ToolResult> {
    if size > limit as u64 {
        return Err(tool_file_size_error(tool_name, limit).with_execution_not_started());
    }
    let mut bytes = Vec::with_capacity(size as usize);
    open_regular_file(path)
        .and_then(|file| file.take(limit as u64 + 1).read_to_end(&mut bytes))
        .map_err(|error| ToolResult::error(format!("Error: Cannot read file: {error}")))?;
    if bytes.len() > limit {
        return Err(tool_file_size_error(tool_name, limit));
    }
    Ok(bytes)
}

pub(crate) fn read_symbol_source(path: &Path) -> Result<String, ToolResult> {
    let metadata = std::fs::metadata(path)
        .map_err(|error| ToolResult::error(format!("Error: Cannot read file: {error}")))?;
    if !metadata.is_file() {
        return Err(ToolResult::error(
            "Error: symbols requires a regular file.".into(),
        ));
    }
    let bytes = read_bounded_tool_file(path, metadata.len(), TEXT_FILE_INPUT_LIMIT, "symbols")?;
    String::from_utf8(bytes)
        .map_err(|error| ToolResult::error(format!("Error: Cannot read file: {error}")))
}

/// Numbered source lines actually delivered within both model and source budgets.
pub struct NumberedReadDelivery {
    pub output: String,
    pub complete_lines: usize,
}

/// Bound a redacted non-line-addressable view without splitting a source marker.
pub fn bound_read_auxiliary(output: String, max_chars: usize, max_bytes: usize) -> String {
    if output.chars().count() <= max_chars && output.len() <= max_bytes {
        return output;
    }
    if max_chars <= 16 || max_bytes <= 16 {
        return String::new();
    }
    let char_end = output
        .char_indices()
        .nth(max_chars - 16)
        .map_or(output.len(), |(index, _)| index);
    astra_text_utils::credential_redaction::truncate_redacted_output(
        output,
        char_end.min(max_bytes - 16),
    )
}

/// Render a redacted source window once. Only fully delivered source lines
/// count toward overlap detection and the file overwrite guard.
pub fn bounded_numbered_source(
    content: &str,
    start_line: usize,
    end_line: usize,
    total_lines: usize,
    max_chars: usize,
    max_bytes: usize,
) -> NumberedReadDelivery {
    use astra_core::runtime_limits::read_file_presentation_limit;
    let safe_chars = read_file_presentation_limit(max_chars);
    let safe_bytes = read_file_presentation_limit(max_bytes);
    let mut output = String::new();
    let mut chars = 0;
    let width = end_line.to_string().len();
    let mut lines = content.split('\n');
    let first = lines.next().unwrap_or_default();
    for (idx, line) in std::iter::once(first).chain(lines).enumerate() {
        let prefix = format!("{:>width$}\t", start_line + idx);
        let overhead = prefix.len() + usize::from(idx > 0);
        let next_chars = chars + overhead + line.chars().count();
        if next_chars > safe_chars || output.len() + overhead + line.len() > safe_bytes {
            // Keep optional search guidance out of the space reserved for source lines.
            for complete_lines in (1..=idx).rev() {
                let last = start_line + complete_lines - 1;
                let suffix = format!(
                    "\n[truncated — delivered through line {last}. Requested through {end_line} of {total_lines}. Continue with start_line={}.]",
                    last + 1
                );
                if output.len() + suffix.len() <= safe_bytes
                    && chars + suffix.chars().count() <= safe_chars
                {
                    output.push_str(&suffix);
                    return NumberedReadDelivery {
                        output,
                        complete_lines,
                    };
                }
                let cut = output.rfind('\n').unwrap_or(0);
                chars -= output[cut..].chars().count();
                output.truncate(cut);
            }
            // No complete line fits alongside a truthful continuation notice.
            // Keep both ends within the *same* read budget, including the notice.
            let prefix = format!("{start_line:>width$}\t");
            let notice = if start_line < end_line {
                format!(
                    " … [middle omitted from oversized line {start_line}. Continue with start_line={}.] … ",
                    start_line + 1
                )
            } else {
                " … [middle omitted. Line exceeds the read budget] … ".to_owned()
            };
            let marker_chars = prefix.len() + notice.chars().count();
            let marker_bytes = prefix.len() + notice.len();
            if marker_chars <= safe_chars && marker_bytes <= safe_bytes {
                let (head, tail) = astra_text_utils::credential_redaction::bounded_redacted_ends(
                    first,
                    safe_chars - marker_chars,
                    safe_bytes - marker_bytes,
                );
                output = format!("{prefix}{head}{notice}{tail}");
            }
            return NumberedReadDelivery {
                output,
                complete_lines: 0,
            };
        }
        if idx > 0 {
            output.push('\n');
        }
        output.push_str(&prefix);
        output.push_str(line);
        chars = next_chars;
    }
    if end_line < total_lines {
        let suffix = format!("\n[showing lines {start_line}-{end_line} of {total_lines}]");
        if chars + suffix.len() <= safe_chars && output.len() + suffix.len() <= safe_bytes {
            output.push_str(&suffix);
        }
    }
    NumberedReadDelivery {
        output,
        complete_lines: end_line.saturating_add(1).saturating_sub(start_line),
    }
}

/// A sample can offer navigation hints, but cannot certify a full-file continuation.
pub fn outline_preview(path: &Path, content: &str, total_lines: usize) -> Option<String> {
    let (text, _) = render_outline(
        path,
        content,
        total_lines,
        None,
        code_intel::OutlineDetail::Names,
    )?;
    Some(text)
}

/// Render a read-only page of declarations in original source coordinates.
pub fn read_file_outline(
    path: &Path,
    content: &str,
    total_lines: usize,
    range: Option<&ReadLineRange>,
    max_chars: usize,
    max_bytes: usize,
) -> String {
    let Some((text, starts)) = render_outline(
        path,
        content,
        total_lines,
        range,
        code_intel::OutlineDetail::Signatures,
    ) else {
        let message = range.map_or_else(
            || format!("(no definitions found in {total_lines}-line file)"),
            |r| {
                format!(
                    "(no definitions found starting in lines {}-{} of {total_lines})",
                    r.start_line, r.end_line
                )
            },
        );
        return bound_read_auxiliary(message, max_chars, max_bytes);
    };
    if text.len() <= max_bytes && text.chars().count() <= max_chars {
        return text;
    }

    // Only advertise a cursor when redaction preserved the row mapping.
    // Never derive source coordinates from a signature or partial display text.
    if text.lines().count() != starts.len() + 1 || !starts.is_sorted() {
        return bound_read_auxiliary(text, max_chars, max_bytes);
    }
    let end = range.map_or(total_lines, |r| r.end_line);
    let notice = |next| {
        format!("[truncated — continue with outline=true, start_line={next}, end_line={end}]")
    };
    // The last line number bounds the cursor width for every earlier page.
    let reserve = notice(end).len();
    let mut rows = text.split_inclusive('\n');
    let header = rows.next().expect("outline header");
    let mut bytes = header.len();
    let mut chars = header.chars().count();
    let mut boundary = None;
    for (index, (&line, row)) in starts.iter().zip(rows).enumerate() {
        if bytes + reserve > max_bytes || chars + reserve > max_chars {
            break;
        }
        if index > 0 && starts[index - 1] != line {
            boundary = Some((bytes, line));
        }
        bytes += row.len();
        chars += row.chars().count();
    }
    if let Some((at, next)) = boundary {
        let mut text = text;
        text.truncate(at);
        text.push_str(&notice(next));
        return text;
    }

    // A whole group starting on one physical line can exceed an entire page.
    // Point to the source and skip the group instead of issuing a looping cursor.
    let line = starts[0];
    let mut hint = format!(
        "[truncated — declarations on line {line} exceed this page. Read line {line} without outline."
    );
    if let Some(next) = starts.iter().find(|&&n| n > line) {
        hint.push_str(&format!(
            " Continue with outline=true, start_line={next}, end_line={end}."
        ));
    }
    hint.push(']');
    bound_read_auxiliary(hint, max_chars, max_bytes)
}

fn render_outline(
    path: &Path,
    content: &str,
    total_lines: usize,
    range: Option<&ReadLineRange>,
    detail: code_intel::OutlineDetail,
) -> Option<(String, Vec<usize>)> {
    let language = code_intel::detect_language(path)?;
    let lines = range.map_or(1..=total_lines, |r| r.start_line..=r.end_line);
    let (outline, starts) = code_intel::generate_outline(content, language, lines, detail);
    if starts.is_empty() {
        return None;
    }
    let safe = astra_text_utils::credential_redaction::redact_credentials_for_display(&outline).0;
    Some((
        format!(
            "# Outline ({total_lines} lines, {} symbols)\n{safe}",
            starts.len()
        ),
        starts,
    ))
}

#[derive(Debug)]
pub struct PreparedWriteFile {
    path: PathBuf,
    path_str: String,
    content: String,
    /// SHA-256 hex digest of the file content as it was read (None for new files).
    /// Verified before commit to detect concurrent modifications.
    original_content_hash: Option<String>,
    original_content: Option<Vec<u8>>,
    /// Exact complete-state no-op established before any staging file,
    /// journal entry, cache invalidation, or workspace generation change.
    already_desired: bool,
    requested_content_state: crate::workspace_observation::WorkspaceFileStateIdentity,
    #[cfg(unix)]
    parent_binding: std::sync::OnceLock<Result<FileParentBinding, String>>,
}

impl PreparedWriteFile {
    fn from_authorized_candidate(
        path: PathBuf,
        logical_path: &str,
        content: String,
        original_bytes: Option<Vec<u8>>,
        requested_content_state: crate::workspace_observation::WorkspaceFileStateIdentity,
    ) -> Self {
        Self {
            path,
            path_str: logical_path.to_string(),
            already_desired: original_bytes.as_deref() == Some(content.as_bytes()),
            original_content_hash: original_bytes
                .as_deref()
                .map(|bytes| format!("{:x}", Sha256::digest(bytes))),
            original_content: original_bytes,
            content,
            requested_content_state,
            #[cfg(unix)]
            parent_binding: std::sync::OnceLock::new(),
        }
    }

    /// Prepare a publication from bytes captured by an authorized adapter.
    /// The caller owns path authorization, read evidence and the workspace
    /// lease; `path` must be the bound mutation target, not a symlink alias.
    /// `None` means confirmed absence, never an unreadable existing file.
    /// This constructor performs no I/O, preserves that exact preimage, and
    /// applies the normal write-file content normalization to the request.
    pub fn from_authorized_preimage(
        path: PathBuf,
        logical_path: &str,
        content: &str,
        original_bytes: Option<Vec<u8>>,
    ) -> Self {
        let requested_content_state =
            crate::workspace_observation::workspace_file_state_identity(content.as_bytes());
        let content = normalize_content_before_write(Path::new(logical_path), content);
        Self::from_authorized_candidate(
            path,
            logical_path,
            content,
            original_bytes,
            requested_content_state,
        )
    }

    /// Prepare a publication from an authorized, already-resolved candidate.
    /// Unlike [`Self::from_authorized_preimage`], this constructor does not
    /// normalize line endings or add a trailing newline: `content` is the
    /// exact UTF-8 candidate that the caller intends to publish. This is used
    /// for localized LSP edits so unrelated bytes remain untouched.
    pub fn from_authorized_exact_candidate(
        path: PathBuf,
        logical_path: &str,
        content: String,
        original_bytes: Option<Vec<u8>>,
    ) -> Self {
        let requested_content_state =
            crate::workspace_observation::workspace_file_state_identity(content.as_bytes());
        Self::from_authorized_candidate(
            path,
            logical_path,
            content,
            original_bytes,
            requested_content_state,
        )
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn content_bytes(&self) -> &[u8] {
        self.content.as_bytes()
    }

    /// Compare read authority with the exact preimage already hashed at preparation.
    pub fn matches_original_digest(&self, digest: [u8; 32]) -> bool {
        self.original_content_hash
            .as_ref()
            .is_some_and(|expected| *expected == hex::encode(digest))
    }

    pub fn original_content_bytes(&self) -> Option<&[u8]> {
        self.original_content.as_deref()
    }

    #[cfg(unix)]
    pub fn parent_binding(&self) -> Option<&FileParentBinding> {
        self.parent_binding
            .get()
            .and_then(|result| result.as_ref().ok())
    }

    #[cfg(unix)]
    fn capture_parent_binding(&self) -> Result<(), String> {
        self.parent_binding
            .get_or_init(|| {
                capture_file_parent(&self.path)
                    .map_err(|error| format!("Error: Cannot bind file directory: {error}"))
            })
            .as_ref()
            .map(|_| ())
            .map_err(Clone::clone)
    }

    /// Owner-derived outcome from the prepared full-state comparison. This is
    /// available before apply so journal owners can avoid recording an undo
    /// entry for an exact no-op; apply still revalidates the preimage hash.
    pub fn is_already_desired(&self) -> bool {
        self.already_desired
    }

    pub fn apply(&self) -> ToolResult {
        if self.already_desired {
            if let Err(error) =
                verify_expected_original_hash(&self.path, self.original_content_hash.as_deref())
            {
                return ToolResult::error(error);
            }
            return ToolResult::text(format!(
                "{} already contains the requested {} bytes; no bytes were written",
                self.path_str,
                self.content.len()
            ))
            .with_workspace_desired_state_converged(
                self.requested_content_state.clone(),
                crate::workspace_observation::workspace_file_state_identity(
                    self.content.as_bytes(),
                ),
            );
        }
        if self.original_content.is_none()
            && let Some(parent) = self.path.parent()
            && let Err(e) = std::fs::create_dir_all(parent)
        {
            return ToolResult::error(format!("Error: Cannot create directories: {e}"));
        }

        #[cfg(unix)]
        if let Err(error) = self.capture_parent_binding() {
            return ToolResult::error(error);
        }

        match write_file_atomic(
            &self.path,
            self.content.as_bytes(),
            self.original_content_hash.as_deref(),
        ) {
            Ok(()) => {
                let message = format!(
                    "Successfully wrote {} bytes to {}",
                    self.content.len(),
                    self.path_str
                );
                ToolResult::text(message).with_workspace_mutation_applied()
            }
            Err(e) => ToolResult::error(e),
        }
    }
}

pub fn prepare_write_file(
    workspace_root: &Path,
    args: &Value,
) -> Result<PreparedWriteFile, ToolResult> {
    inline_lookup(prepare_write_file_with_discovery(
        workspace_root,
        args,
        FileDiscovery::Inline,
    ))
}

pub async fn prepare_write_file_with_discovery(
    workspace_root: &Path,
    args: &Value,
    discovery: FileDiscovery<'_>,
) -> Result<PreparedWriteFile, ToolResult> {
    let Some(input) = args.as_object() else {
        return Err(ToolResult::error(
            "Error: write_file arguments must be an object".into(),
        ));
    };
    reject_unknown_fields(
        input,
        "write_file",
        &["content", "delete", "path", "_tool_call_id"],
    )
    .map_err(ToolResult::error)?;

    let path_str = match args.get("path").and_then(|v| v.as_str()) {
        Some(p) => p,
        None => {
            return Err(ToolResult::error(
                "Error: Missing 'path' parameter. Retry write_file with both path and content. Do not switch to bash or python just to write this file.".into(),
            ));
        }
    };
    let content = match args.get("content").and_then(|v| v.as_str()) {
        Some(c) => c,
        None => {
            return Err(ToolResult::error(
                "Error: Missing 'content' parameter. Retry write_file with both path and content. Do not switch to bash or python just to write this file.".into(),
            ));
        }
    };
    let path = resolve_write_target_path(workspace_root, path_str, "write_file", discovery).await?;
    // Content normalization is part of the invocation contract.  Base it on
    // the path spelling the caller supplied, not on a second canonical path
    // resolution.  The owner has already resolved and authorized `path`; a
    // later receipt check must not silently apply a different sandbox policy
    // (for example for an explicitly allowed absolute path).
    let existing_bytes = match read_regular_file(&path) {
        Ok(bytes) => Some(bytes),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => {
            return Err(ToolResult::error(format!(
                "Error: Cannot read file before write: {error}"
            )));
        }
    };
    Ok(PreparedWriteFile::from_authorized_preimage(
        path,
        path_str,
        content,
        existing_bytes,
    ))
}

pub fn write_file(workspace_root: &Path, args: &Value) -> ToolResult {
    inline_lookup(write_file_with_discovery(
        workspace_root,
        args,
        FileDiscovery::Inline,
    ))
}

pub(crate) async fn write_file_with_discovery(
    workspace_root: &Path,
    args: &Value,
    discovery: FileDiscovery<'_>,
) -> ToolResult {
    match prepare_write_file_with_discovery(workspace_root, args, discovery).await {
        Ok(prepared) => match discovery.check_cancelled("write_file") {
            Ok(()) => prepared.apply(),
            Err(error) => error,
        },
        Err(error) => error,
    }
}

#[derive(Debug)]
pub struct PreparedStrReplace {
    publication: PreparedWriteFile,
    dry_run: bool,
    matched_range: std::ops::Range<usize>,
    replacement: String,
    match_strategy: Option<&'static str>,
    occurrence_count: usize,
    success_message: String,
}

impl PreparedStrReplace {
    pub fn matched_text(&self) -> &str {
        std::str::from_utf8(&self.original_content_bytes()[self.matched_range.clone()])
            .expect("captured text preimage is UTF-8")
    }

    pub fn replacement(&self) -> &str {
        &self.replacement
    }
    pub fn match_strategy(&self) -> Option<&'static str> {
        self.match_strategy
    }
    pub fn occurrence_count(&self) -> usize {
        self.occurrence_count
    }
    pub fn first_edit_start(&self) -> usize {
        self.matched_range.start
    }

    pub fn path(&self) -> &Path {
        self.publication.path()
    }

    pub fn new_content_bytes(&self) -> &[u8] {
        self.publication.content_bytes()
    }

    pub fn is_dry_run(&self) -> bool {
        self.dry_run
    }

    pub fn original_content_bytes(&self) -> &[u8] {
        self.publication
            .original_content_bytes()
            .expect("replacement captures an existing target")
    }

    pub fn apply(&self) -> ToolResult {
        if self.dry_run {
            return ToolResult::text(self.success_message.clone());
        }
        let mut result = self.publication.apply();
        if !result.is_error {
            result.output = self.success_message.clone();
        }
        result
    }

    pub fn publication(&self) -> &PreparedWriteFile {
        &self.publication
    }
}

fn replacement_match_failure(mut result: ToolResult, strategy: &str, outcome: &str) -> ToolResult {
    let metadata = result.metadata.get_or_insert_with(Default::default);
    metadata.insert(
        "replacement_match_strategy".into(),
        Value::String(strategy.into()),
    );
    metadata.insert(
        "replacement_match_outcome".into(),
        Value::String(outcome.into()),
    );
    result.with_workspace_mutation_not_applied()
}

fn resolve_replacement_match<'a>(
    content: &'a str,
    old_str: &'a str,
    new_str: &'a str,
    path_str: &str,
    replace_all: bool,
    edit_index: Option<usize>,
) -> Result<(&'a str, Cow<'a, str>, Option<&'static str>), ToolResult> {
    let count = content.matches(old_str).count();
    if count > 0 {
        let overlapping = (count == 1 && !replace_all)
            .then(|| astra_text_utils::first_two_match_positions(content, old_str))
            .flatten();
        if !replace_all && (count > 1 || overlapping.is_some()) {
            let label = edit_index.map_or_else(
                || "old_str".to_owned(),
                |index| format!("edit[{index}] old_str"),
            );
            let next = if edit_index.is_some() {
                "Add surrounding context so the batch anchor matches exactly once."
            } else {
                "Add surrounding context to match exactly once, or use replace_all=true to replace every occurrence."
            };
            let detail = if overlapping.is_some() {
                "old_str matched at least 2 overlapping locations; anchors must be unique."
                    .to_string()
            } else {
                format!("old_str matched {count} times; anchors must be unique.")
            };
            let mut message = str_replace_fail(
                &format!("{label} is ambiguous in {path_str}."),
                &detail,
                next,
            );
            let positions: Vec<_> = overlapping.map_or_else(
                || {
                    content
                        .match_indices(old_str)
                        .take(10)
                        .map(|(offset, _)| offset)
                        .collect()
                },
                |(first, second)| vec![first, second],
            );
            let locations: Vec<_> = positions
                .into_iter()
                .map(|offset| {
                    content[..offset]
                        .bytes()
                        .filter(|byte| *byte == b'\n')
                        .count()
                        + 1
                })
                .collect();
            message.push_str(&format!("\nLocations (match start lines): {locations:?}\n"));
            return Err(replacement_match_failure(
                caller_correctable_no_effect(
                    message,
                    astra_core::ToolRecoveryAction::CorrectArguments,
                ),
                "exact",
                "ambiguous",
            ));
        }
        return Ok((old_str, Cow::Borrowed(new_str), None));
    }
    let normalized_quote_count = quote_normalized_match_count(content, old_str);
    if normalized_quote_count > 1 && !replace_all {
        return Err(replacement_match_failure(
            caller_correctable_no_effect(
                format!(
                    "Error: old_str found {normalized_quote_count} times in {path_str} after normalizing curly quotes. Make old_str more specific to match exactly once."
                ),
                astra_core::ToolRecoveryAction::CorrectArguments,
            ),
            crate::fuzzy_replacer::STRATEGY_QUOTE_NORMALIZED,
            "ambiguous",
        ));
    }
    let Some(matched) = fuzzy_find_replacement(content, old_str, replace_all) else {
        if replace_all && normalized_quote_count > 1 {
            return Err(replacement_match_failure(
                caller_correctable_no_effect(
                    str_replace_fail(
                        &format!("Cannot replace_all in {path_str}."),
                        &format!(
                            "old_str matches {normalized_quote_count} occurrences after normalizing curly quotes, but the file mixes straight and curly quote forms."
                        ),
                        "Split into targeted edits with surrounding context, or normalize the quote style first.",
                    ),
                    astra_core::ToolRecoveryAction::CorrectArguments,
                ),
                crate::fuzzy_replacer::STRATEGY_QUOTE_NORMALIZED,
                "ambiguous",
            ));
        }
        let message = match edit_index {
            Some(index) => str_replace_not_found_hint_for_edit(path_str, content, old_str, index),
            None => str_replace_not_found_hint(path_str, content, old_str),
        };
        return Err(replacement_match_failure(
            caller_correctable_no_effect(
                message,
                astra_core::ToolRecoveryAction::ReadTargetedRange,
            ),
            "none",
            "not_found",
        ));
    };
    let replacement = if matched.is_quote_normalized() {
        Cow::Owned(preserve_quote_style(old_str, matched.actual, new_str))
    } else {
        Cow::Borrowed(new_str)
    };
    Ok((matched.actual, replacement, Some(matched.strategy)))
}

struct ReplacementArguments<'a> {
    path_str: &'a str,
    old_str: &'a str,
    new_str: &'a str,
    replace_all: bool,
    dry_run: bool,
    allow_structural_change: bool,
}

fn replacement_arguments(args: &Value) -> Result<ReplacementArguments<'_>, ToolResult> {
    let path_str = match args.get("path").and_then(|v| v.as_str()) {
        Some(p) => p,
        None => {
            return Err(ToolResult::error(
        "Error: Missing 'path' parameter. Retry str_replace with path plus either old_str/new_str or edits.".into(),
        ));
        }
    };
    let old_str = match args.get("old_str").and_then(|v| v.as_str()) {
        Some(s) => s,
        None => {
            return Err(ToolResult::error(
        "Error: Missing 'old_str' parameter. Retry str_replace single-edit mode with path, old_str, and new_str; or use edits for batch mode.".into(),
        ));
        }
    };
    let new_str = match args.get("new_str").and_then(|v| v.as_str()) {
        Some(s) => s,
        None => {
            return Err(ToolResult::error(
        "Error: Missing 'new_str' parameter. Retry str_replace single-edit mode with path, old_str, and new_str; or use edits for batch mode.".into(),
        ));
        }
    };
    astra_text_utils::credential_redaction::reject_redaction_markers_in_replacement(new_str)
        .map_err(ToolResult::error)?;
    validate_str_replace_anchor("str_replace", old_str).map_err(ToolResult::error)?;
    if old_str == new_str {
        return Err(replacement_no_effect(str_replace_fail(
            "old_str and new_str are identical — no change needed.",
            "The replacement is a no-op; the file would be unchanged.",
            "Provide a new_str that actually differs from old_str, or skip the edit.",
        )));
    }
    let replace_all = args
        .get("replace_all")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let dry_run = args
        .get("dry_run")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let allow_structural_change = args
        .get("allow_structural_change")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    if let Some(err) =
        check_anchor_vs_replacement_size("str_replace", old_str, new_str, replace_all)
    {
        return Err(ToolResult::error(err));
    }

    Ok(ReplacementArguments {
        path_str,
        old_str,
        new_str,
        replace_all,
        dry_run,
        allow_structural_change,
    })
}

/// Validate single-edit parameters without resolving or reading a target.
pub fn validate_str_replace_args(args: &Value) -> Result<(), ToolResult> {
    validated_single_edit_args(args).map(|_| ())
}

/// This boundary runs before target resolution or content reads. Later
/// preimage/match/publication failures must retain their own execution facts.
fn validated_single_edit_args(args: &Value) -> Result<Value, ToolResult> {
    normalize_str_replace_args(args)
        .map_err(ToolResult::error)
        .and_then(|args| {
            replacement_arguments(&args)?;
            Ok(args)
        })
        .map_err(str_replace_argument_rejection)
}

fn str_replace_argument_rejection(mut error: ToolResult) -> ToolResult {
    if error
        .metadata
        .as_ref()
        .is_none_or(|fields| !fields.contains_key("recovery_evidence"))
    {
        error = error.with_failure_evidence(astra_core::ToolFailureEvidence::from_error_kind(
            astra_core::ErrorKind::ToolInvalidArgs,
        ));
    }
    error
        .with_workspace_mutation_not_applied()
        .with_execution_not_started()
}

/// Normalize a new invocation before target binding or content reads.
/// Preserve pure normalization rejection as a source-authored execution fact.
/// Callers already holding a preimage use `normalize_str_replace_args` instead.
pub fn normalize_str_replace_invocation_args(args: &Value) -> Result<Value, ToolResult> {
    normalize_str_replace_args(args)
        .map_err(ToolResult::error)
        .map_err(str_replace_argument_rejection)
}

fn replacement_no_effect(message: String) -> ToolResult {
    caller_correctable_no_effect(message, astra_core::ToolRecoveryAction::CorrectArguments)
        .with_workspace_mutation_not_applied()
}

pub fn prepare_str_replace(
    workspace_root: &Path,
    args: &Value,
) -> Result<PreparedStrReplace, ToolResult> {
    inline_lookup(prepare_str_replace_with_discovery(
        workspace_root,
        args,
        FileDiscovery::Inline,
    ))
}

pub async fn prepare_str_replace_with_discovery(
    workspace_root: &Path,
    args: &Value,
    discovery: FileDiscovery<'_>,
) -> Result<PreparedStrReplace, ToolResult> {
    prepare_str_replace_inner(workspace_root, args, discovery)
        .await
        .map_err(ToolResult::with_workspace_mutation_not_applied)
}

async fn prepare_str_replace_inner(
    workspace_root: &Path,
    args: &Value,
    discovery: FileDiscovery<'_>,
) -> Result<PreparedStrReplace, ToolResult> {
    let args = validated_single_edit_args(args)?;
    let path_str = args["path"].as_str().expect("validated single-edit path");
    let path =
        resolve_existing_path_for_tool(workspace_root, path_str, "str_replace", discovery).await?;
    let content = read_regular_text(&path)
        .map_err(|error| ToolResult::error(format!("Error: Cannot read file: {error}")))?;
    PreparedStrReplace::from_authorized_preimage(path, content, &args)
}

impl PreparedStrReplace {
    /// Builds an edit from a target and UTF-8 preimage captured by the caller's
    /// workspace authority. `path` must be the authorized bound referent,
    /// rather than a symlink alias; `args.path` is only a display label.
    /// This constructor performs no filesystem access; publication still
    /// verifies that the captured preimage has not changed.
    pub fn from_authorized_preimage(
        path: PathBuf,
        content: String,
        args: &Value,
    ) -> Result<Self, ToolResult> {
        Self::from_authorized_preimage_inner(path, content, args)
            .map_err(ToolResult::with_workspace_mutation_not_applied)
    }

    fn from_authorized_preimage_inner(
        path: PathBuf,
        content: String,
        args: &Value,
    ) -> Result<Self, ToolResult> {
        let args = normalize_str_replace_args(args).map_err(ToolResult::error)?;
        let args = &args;
        let ReplacementArguments {
            path_str,
            old_str,
            new_str,
            replace_all,
            dry_run,
            allow_structural_change,
        } = replacement_arguments(args)?;

        // Credential values are intentionally unavailable in model context.  A
        // complete non-secret redaction marker is a safe edit reference: resolve
        // it against the raw file at execution time, and fail closed on forged or
        // ambiguous references instead of asking the model to repeat the secret.
        let redaction_reference = astra_text_utils::credential_redaction::resolve_redacted_anchor(
            &content,
            old_str,
            replace_all,
        )
        .map_err(ToolResult::error)?;
        let old_str = redaction_reference.as_deref().unwrap_or(old_str);
        // Resolve opaque anchors before deciding whether this is a no-op.  A
        // marker can differ from the source value while still resolving to the
        // exact new_str (for example when a credential-shaped placeholder was
        // already applied).  Such a request must not write, journal, advance the
        // workspace generation, or emit a mutation-success sentinel.
        if old_str == new_str {
            return Err(replacement_no_effect(str_replace_fail(
                "the resolved old_str already equals new_str — no change needed.",
                "The anchor resolved successfully, but the file already contains the requested replacement.",
                "Choose a different new_str or skip this edit; no bytes were changed.",
            )));
        }

        let count = content.matches(old_str).count();
        let (anchor, replacement, match_strategy) =
            resolve_replacement_match(&content, old_str, new_str, path_str, replace_all, None)?;
        let mut new_content = if replace_all {
            content.replace(anchor, &replacement)
        } else {
            content.replacen(anchor, &replacement, 1)
        };
        if new_content == content {
            return Err(replacement_no_effect(str_replace_fail(
                "the resolved replacement would not change the file.",
                "The anchor matched, but the resulting file bytes are identical to the current content.",
                "Choose a different new_str or skip this edit; no bytes were changed.",
            )));
        }
        if !allow_structural_change {
            validate_structural_edit(&path, &content, &new_content, anchor, &replacement)
                .map_err(replacement_no_effect)?;
        }
        new_content = normalize_content_before_write(&path, &new_content);
        if new_content == content {
            return Err(replacement_no_effect(str_replace_fail(
                "the normalized replacement would not change the file.",
                "The anchor matched, but deterministic newline/format normalization returns the exact original bytes.",
                "Choose a replacement that changes the normalized file, or skip this edit; no bytes were changed.",
            )));
        }
        let success_message = if dry_run {
            unified_diff(&content, &new_content, path_str)
        } else if let Some(strategy) = match_strategy {
            format!("Successfully replaced text in {path_str} (matched via {strategy})")
        } else if replace_all {
            format!(
                "Successfully replaced text in {} ({count} occurrences)",
                path_str
            )
        } else {
            format!("Successfully replaced text in {}", path_str)
        };
        let match_start = content
            .find(anchor)
            .expect("resolved anchor occurs in preimage");
        let matched_range = match_start..match_start + anchor.len();
        let replacement = replacement.into_owned();
        let publication = PreparedWriteFile::from_authorized_exact_candidate(
            path,
            path_str,
            new_content,
            Some(content.into_bytes()),
        );
        Ok(PreparedStrReplace {
            publication,
            matched_range,
            replacement,
            match_strategy,
            occurrence_count: count,
            dry_run,
            success_message,
        })
    }
}
pub fn str_replace(workspace_root: &Path, args: &Value) -> ToolResult {
    inline_lookup(str_replace_with_discovery(
        workspace_root,
        args,
        FileDiscovery::Inline,
    ))
}

pub(crate) async fn str_replace_with_discovery(
    workspace_root: &Path,
    args: &Value,
    discovery: FileDiscovery<'_>,
) -> ToolResult {
    let args = match normalize_str_replace_invocation_args(args) {
        Ok(args) => args,
        Err(error) => return error,
    };
    if args.get("edits").and_then(Value::as_array).is_some() {
        return multi_path_edit(workspace_root, &args, discovery).await;
    }
    match prepare_str_replace_with_discovery(workspace_root, &args, discovery).await {
        Ok(prepared) => match discovery.check_cancelled("str_replace") {
            Ok(()) => prepared.apply(),
            Err(error) => error,
        },
        Err(error) => error,
    }
}

#[derive(Debug)]
pub struct PreparedMultiEdit {
    publication: PreparedWriteFile,
    edit_count: usize,
    fuzzy_applications: Vec<(usize, &'static str)>,
    first_edit_start: Option<usize>,
    dry_run: bool,
}

impl PreparedMultiEdit {
    pub fn fuzzy_applications(&self) -> &[(usize, &'static str)] {
        &self.fuzzy_applications
    }

    pub fn first_edit_start(&self) -> Option<usize> {
        self.first_edit_start
    }

    pub fn path(&self) -> &Path {
        self.publication.path()
    }

    pub fn new_content_bytes(&self) -> &[u8] {
        self.publication.content_bytes()
    }

    pub fn original_content_bytes(&self) -> &[u8] {
        self.publication
            .original_content_bytes()
            .expect("batch captures an existing target")
    }

    pub fn apply(&self) -> ToolResult {
        if self.dry_run {
            return ToolResult::text(format!(
                "Dry run: {} edit(s) would be applied to {}",
                self.edit_count, self.publication.path_str
            ));
        }

        let mut result = self.publication.apply();
        if !result.is_error {
            result.output = format!(
                "Successfully applied {} edit(s) to {}",
                self.edit_count, self.publication.path_str
            );
        }
        result
    }

    pub fn publication(&self) -> &PreparedWriteFile {
        &self.publication
    }
}

pub fn prepare_multi_edit(
    workspace_root: &Path,
    args: &Value,
) -> Result<PreparedMultiEdit, ToolResult> {
    inline_lookup(prepare_multi_edit_with_discovery(
        workspace_root,
        args,
        FileDiscovery::Inline,
    ))
}

pub async fn prepare_multi_edit_with_discovery(
    workspace_root: &Path,
    args: &Value,
    discovery: FileDiscovery<'_>,
) -> Result<PreparedMultiEdit, ToolResult> {
    // This phase only resolves and validates inputs and reads preimages. It
    // cannot mutate the workspace; its boundary is therefore the source of
    // the no-effect fact for every preparation failure, including failures
    // that do not have a caller-recovery classification.
    prepare_multi_edit_inner(workspace_root, args, discovery)
        .await
        .map_err(ToolResult::with_workspace_mutation_not_applied)
}

fn batch_arguments(args: &Value) -> Result<(&str, &[Value]), ToolResult> {
    let path_str = match args.get("path").and_then(|v| v.as_str()) {
        Some(p) => p,
        None => {
            return Err(ToolResult::error(
        "Error: Missing 'path' parameter. Retry str_replace batch mode with path and edits.".into(),
        ));
        }
    };
    let edits = match args.get("edits").and_then(|v| v.as_array()) {
        Some(e) => e,
        None => return Err(ToolResult::error("Error: Missing 'edits' array".into())),
    };
    if edits.is_empty() {
        return Err(ToolResult::error("Error: 'edits' array is empty".into()));
    }
    Ok((path_str, edits))
}

async fn prepare_multi_edit_inner(
    workspace_root: &Path,
    args: &Value,
    discovery: FileDiscovery<'_>,
) -> Result<PreparedMultiEdit, ToolResult> {
    let args = normalize_str_replace_args(args).map_err(ToolResult::error)?;
    let path_str = batch_arguments(&args)?.0;
    let path =
        resolve_existing_path_for_tool(workspace_root, path_str, "multi_edit", discovery).await?;
    let content = read_regular_text(&path)
        .map_err(|error| ToolResult::error(format!("Error: Cannot read file: {error}")))?;
    PreparedMultiEdit::from_authorized_preimage(path, content, &args)
}

impl PreparedMultiEdit {
    /// Builds a batch from a caller-authorized target and captured preimage.
    /// `path` must be the authorized bound referent; `args.path` is only a
    /// display label. No path resolution or file access occurs until publication.
    pub fn from_authorized_preimage(
        path: PathBuf,
        content: String,
        args: &Value,
    ) -> Result<Self, ToolResult> {
        Self::from_authorized_preimage_inner(path, content, args)
            .map_err(ToolResult::with_workspace_mutation_not_applied)
    }

    fn from_authorized_preimage_inner(
        path: PathBuf,
        content: String,
        args: &Value,
    ) -> Result<Self, ToolResult> {
        let args = normalize_str_replace_args(args).map_err(ToolResult::error)?;
        let args = &args;
        let (path_str, edits) = batch_arguments(args)?;
        let dry_run = args
            .get("dry_run")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let allow_structural_change = args
            .get("allow_structural_change")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);

        let original_content = content;
        let mut working = original_content.clone();
        let mut fuzzy_applications = Vec::new();
        let mut first_edit_start = None;
        let mut fuzzy_regions: Vec<std::ops::Range<usize>> = Vec::new();
        for (i, edit) in edits.iter().enumerate() {
            let old_str = match edit.get("old_str").and_then(|v| v.as_str()) {
                Some(s) => s,
                None => {
                    return Err(ToolResult::error(format!(
                        "Error: edit[{i}] missing 'old_str'"
                    )));
                }
            };
            let new_str = match edit.get("new_str").and_then(|v| v.as_str()) {
                Some(s) => s,
                None => {
                    return Err(ToolResult::error(format!(
                        "Error: edit[{i}] missing 'new_str'"
                    )));
                }
            };
            astra_text_utils::credential_redaction::reject_redaction_markers_in_replacement(
                new_str,
            )
            .map_err(ToolResult::error)?;
            validate_str_replace_anchor(&format!("edit[{i}]"), old_str)
                .map_err(ToolResult::error)?;
            let redaction_reference =
                astra_text_utils::credential_redaction::resolve_redacted_anchor(
                    &working, old_str, false,
                )
                .map_err(ToolResult::error)?;
            let old_str = redaction_reference.as_deref().unwrap_or(old_str);
            if old_str == new_str {
                return Err(caller_correctable_no_effect(
                    str_replace_fail(
                        &format!("edit[{i}] is a no-op."),
                        "old_str and new_str are byte-for-byte identical.",
                        "Remove this edit, or fix new_str to reflect the intended change.",
                    ),
                    astra_core::ToolRecoveryAction::CorrectArguments,
                ));
            }
            if let Some(err) =
                check_anchor_vs_replacement_size(&format!("edit[{i}]"), old_str, new_str, false)
            {
                return Err(ToolResult::error(err));
            }
            let (anchor, replacement, strategy) =
                resolve_replacement_match(&working, old_str, new_str, path_str, false, Some(i))?;
            let start = working
                .find(anchor)
                .expect("resolved anchor occurs in current buffer");
            let end = start + anchor.len();
            if i == 0 {
                first_edit_start = Some(start);
            }
            if let Some(strategy) = strategy {
                fuzzy_applications.push((i, strategy));
            }
            if strategy.is_some()
                && fuzzy_regions
                    .iter()
                    .any(|region| start < region.end && region.start < end)
            {
                return Err(caller_correctable_no_effect(
                    format!(
                        "Error: edit[{i}] overlaps an earlier fuzzy replacement; use the exact updated text as its anchor."
                    ),
                    astra_core::ToolRecoveryAction::CorrectArguments,
                ));
            }
            let next = working.replacen(anchor, &replacement, 1);
            if next == working {
                return Err(caller_correctable_no_effect(
                    format!("Error: edit[{i}] resolved replacement would not change the file."),
                    astra_core::ToolRecoveryAction::CorrectArguments,
                ));
            }
            // Keep prior fuzzy regions in coordinates of the next buffer.
            // Exact sequential edits remain legal, including edits of earlier results.
            let map_boundary = |position: usize, right: bool| {
                if position >= end {
                    start + replacement.len() + (position - end)
                } else if position > start {
                    start + if right { replacement.len() } else { 0 }
                } else {
                    position
                }
            };
            for region in &mut fuzzy_regions {
                region.start = map_boundary(region.start, false);
                region.end = map_boundary(region.end, true);
            }
            if strategy.is_some() {
                fuzzy_regions.push(start..start + replacement.len());
            }
            if !allow_structural_change {
                validate_structural_edit(&path, &working, &next, anchor, &replacement)
                    .map_err(replacement_no_effect)?;
            }
            working = next;
        }
        working = normalize_content_before_write(&path, &working);
        if working == original_content {
            return Err(caller_correctable_no_effect(
                str_replace_fail(
                    "the normalized batch replacement would not change the file.",
                    "The edits cancel out after deterministic newline normalization, so the final bytes equal the original.",
                    "Change or remove the no-op edit; no bytes were changed.",
                ),
                astra_core::ToolRecoveryAction::CorrectArguments,
            ));
        }

        let publication = PreparedWriteFile::from_authorized_exact_candidate(
            path,
            path_str,
            working,
            Some(original_content.into_bytes()),
        );
        Ok(PreparedMultiEdit {
            publication,
            edit_count: edits.len(),
            fuzzy_applications,
            first_edit_start,
            dry_run,
        })
    }
}

#[derive(Debug)]
pub struct PreparedDeleteFile {
    path: PathBuf,
    path_str: String,
    before_content: Vec<u8>,
    #[cfg(unix)]
    parent_binding: std::sync::OnceLock<Option<FileParentBinding>>,
}

impl PreparedDeleteFile {
    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn before_content(&self) -> &[u8] {
        &self.before_content
    }

    #[cfg(unix)]
    pub fn parent_binding(&self) -> Option<&FileParentBinding> {
        self.parent_binding.get().and_then(Option::as_ref)
    }

    pub fn apply(&self) -> ToolResult {
        #[cfg(unix)]
        let result = match self
            .parent_binding
            .get_or_init(|| capture_file_parent(&self.path).ok())
        {
            Some(parent) => {
                restore_file_in_bound_parent(parent, &self.path, Some(&self.before_content), None)
            }
            None => Err(std::io::Error::other("cannot bind file directory")),
        };
        #[cfg(not(unix))]
        let result = {
            let hash = format!("{:x}", Sha256::digest(&self.before_content));
            if let Err(error) = verify_expected_original_hash(&self.path, Some(&hash)) {
                return ToolResult::error(error);
            }
            std::fs::remove_file(&self.path)
        };
        match result {
            Ok(()) => ToolResult::text(format!("Successfully deleted {}", self.path_str))
                .with_workspace_mutation_applied(),
            Err(e) => ToolResult::error(format!("Error: Cannot delete file: {e}")),
        }
    }

    pub fn into_before_content(self) -> Vec<u8> {
        self.before_content
    }
}

pub fn prepare_delete_file(
    workspace_root: &Path,
    args: &Value,
) -> Result<PreparedDeleteFile, ToolResult> {
    inline_lookup(prepare_delete_file_with_discovery(
        workspace_root,
        args,
        FileDiscovery::Inline,
    ))
}

pub async fn prepare_delete_file_with_discovery(
    workspace_root: &Path,
    args: &Value,
    discovery: FileDiscovery<'_>,
) -> Result<PreparedDeleteFile, ToolResult> {
    let path_str = match args.get("path").and_then(|v| v.as_str()) {
        Some(p) => p,
        None => return Err(ToolResult::error("Error: Missing 'path' parameter".into())),
    };
    let path =
        resolve_existing_path_for_tool(workspace_root, path_str, "delete_file", discovery).await?;

    if !path.exists() {
        return Err(ToolResult::error(format!(
            "Error: File not found: {path_str}"
        )));
    }

    let before_content = match read_regular_file(&path) {
        Ok(content) => content,
        Err(e) => {
            return Err(ToolResult::error(format!(
                "Error: Cannot read file before delete: {e}"
            )));
        }
    };

    Ok(PreparedDeleteFile {
        path,
        path_str: path_str.to_string(),
        before_content,
        #[cfg(unix)]
        parent_binding: std::sync::OnceLock::new(),
    })
}

pub fn delete_file(workspace_root: &Path, args: &Value) -> ToolResult {
    inline_lookup(delete_file_with_discovery(
        workspace_root,
        args,
        FileDiscovery::Inline,
    ))
}

pub(crate) async fn delete_file_with_discovery(
    workspace_root: &Path,
    args: &Value,
    discovery: FileDiscovery<'_>,
) -> ToolResult {
    let path_str = match args.get("path").and_then(|v| v.as_str()) {
        Some(p) => p,
        None => return ToolResult::error("Error: Missing 'path' parameter".into()),
    };
    let path =
        match resolve_existing_path_for_tool(workspace_root, path_str, "delete_file", discovery)
            .await
        {
            Ok(p) => p,
            Err(e) => return e,
        };

    if !path.exists() {
        return ToolResult::error(format!("Error: File not found: {path_str}"));
    }

    if let Err(error) = discovery.check_cancelled("delete_file") {
        return error;
    }
    match std::fs::remove_file(&path) {
        Ok(()) => ToolResult::text(format!("Successfully deleted {path_str}"))
            .with_workspace_mutation_applied(),
        Err(e) => ToolResult::error(format!("Error: Cannot delete file: {e}")),
    }
}

pub fn list_dir(workspace_root: &Path, args: &Value) -> ToolResult {
    let path_str = args.get("path").and_then(|v| v.as_str()).unwrap_or(".");
    let path = match resolve_path(workspace_root, path_str) {
        Ok(p) => p,
        Err(e) => return ToolResult::error(e),
    };

    let entries = match std::fs::read_dir(&path) {
        Ok(entries) => entries,
        Err(e) => return ToolResult::error(format!("Error: Cannot list directory: {e}")),
    };

    let mut result = Vec::new();
    let mut regular_names = Vec::new();
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().to_string();
        let is_dir = entry.file_type().map(|t| t.is_dir()).unwrap_or(false);
        if is_dir {
            result.push(format!("{name}/"));
        } else {
            regular_names.push(name.clone());
            result.push(name);
        }
    }
    result.sort();

    // A directory listing is often the first observation in a recovery or
    // forensic task.  Surface a cheap, generic signal when one filename is a
    // delimiter-bounded companion of another (for example `source` and
    // `source-journal`), because opening the primary with a stateful parser
    // can implicitly consume or rewrite the companion.  This is advisory:
    // it never hides files, denies bash, or guesses a format-specific name.
    let names: HashSet<&str> = regular_names.iter().map(String::as_str).collect();
    let mut companion_groups = HashSet::new();
    for name in &regular_names {
        for (index, _) in name.match_indices(['.', '-', '_', '~']) {
            let prefix = &name[..index];
            if names.contains(prefix) {
                companion_groups.insert(prefix);
            }
        }
    }
    let mut companion_groups: Vec<_> = companion_groups.into_iter().collect();
    companion_groups.sort_unstable();
    if !companion_groups.is_empty() {
        result.push(format!(
            "Advisory: related source/companion artifacts detected ({}) — for recovery, forensics, migration, or other stateful inspection, copy and checksum the source and companions before opening them with a parser or CLI; the tool may checkpoint, normalize, truncate, lock, or delete them implicitly.",
            companion_groups.join(", ")
        ));
    }
    ToolResult::text(result.join("\n"))
}

/// Apply multiple edits to a single file atomically (all-or-nothing).
///
/// Each edit must have `old_str` and `new_str`. All edits are validated
/// first (no partial application). `old_str` must match exactly once.
pub fn multi_edit(workspace_root: &Path, args: &Value) -> ToolResult {
    inline_lookup(multi_edit_with_discovery(
        workspace_root,
        args,
        FileDiscovery::Inline,
    ))
}

pub(crate) async fn multi_edit_with_discovery(
    workspace_root: &Path,
    args: &Value,
    discovery: FileDiscovery<'_>,
) -> ToolResult {
    match prepare_multi_edit_with_discovery(workspace_root, args, discovery).await {
        Ok(prepared) => match discovery.check_cancelled("multi_edit") {
            Ok(()) => prepared.apply(),
            Err(error) => error,
        },
        Err(error) => error,
    }
}

#[derive(Debug)]
pub struct PreparedMultiPathEdit {
    prepared: Vec<PreparedMultiEdit>,
    #[cfg(test)]
    rename_failure_index: Option<usize>,
}

impl PreparedMultiPathEdit {
    /// Assemble candidates captured by one workspace authority, without I/O.
    /// Aliases must not publish competing candidates to the same bound target.
    pub fn from_authorized_edits(prepared: Vec<PreparedMultiEdit>) -> Result<Self, ToolResult> {
        if prepared.is_empty() {
            return Err(replacement_no_effect(
                "Error: batch contains no file edits".into(),
            ));
        }
        let mut targets = std::collections::HashSet::new();
        let dry_run = prepared[0].dry_run;
        for edit in &prepared {
            if !targets.insert(edit.path().to_path_buf()) {
                return Err(replacement_no_effect("Error: multiple batch paths refer to the same bound target; group its edits under one path.".into()));
            }
            if edit.dry_run != dry_run {
                return Err(replacement_no_effect(
                    "Error: batch candidates disagree on dry_run".into(),
                ));
            }
        }
        Ok(Self {
            prepared,
            #[cfg(test)]
            rename_failure_index: None,
        })
    }

    pub fn prepared_edits(&self) -> &[PreparedMultiEdit] {
        &self.prepared
    }

    pub fn apply(&self) -> ToolResult {
        self.apply_with_committed(|_| {})
    }

    pub fn apply_with_committed(
        &self,
        mut on_committed: impl FnMut(&PreparedMultiEdit),
    ) -> ToolResult {
        if self.prepared.iter().all(|prepared| prepared.dry_run) {
            let messages: Vec<String> = self
                .prepared
                .iter()
                .map(|prepared| {
                    format!(
                        "Dry run: {} edit(s) would be applied to {}",
                        prepared.edit_count, prepared.publication.path_str
                    )
                })
                .collect();
            return ToolResult::text(if messages.len() == 1 {
                messages.into_iter().next().unwrap_or_default()
            } else {
                format!(
                    "Dry run: edits would be applied to {} file(s)\n{}",
                    self.prepared.len(),
                    messages.join("\n")
                )
            });
        }

        // Stage every file before publication. Each publication is atomic;
        // this is not an all-or-nothing transaction across multiple files.
        // Owned staging files clean themselves up on every failure path.
        let mut staging_entries = Vec::with_capacity(self.prepared.len());

        // Phase 1: Stage all files.
        for prepared in &self.prepared {
            if prepared.dry_run {
                // Dry-run batches are handled before reaching this point.
                continue;
            }
            #[cfg(unix)]
            if let Err(error) = prepared.publication.capture_parent_binding() {
                return ToolResult::error(error);
            }
            let staging = match stage_file(prepared.path(), prepared.new_content_bytes()) {
                Ok(staging) => staging,
                Err(error) => return ToolResult::error(error),
            };
            staging_entries.push((staging, prepared));
        }

        // Re-check all targets immediately before the first rename. This
        // catches edits made while staging without leaving a partial
        // multi-file commit behind.
        for (_, prepared) in &staging_entries {
            if let Err(error) = verify_expected_original_hash(
                prepared.path(),
                prepared.publication.original_content_hash.as_deref(),
            ) {
                return ToolResult::error(error);
            }
        }

        // Phase 2: Commit all staged files via atomic rename.
        let mut messages = Vec::with_capacity(staging_entries.len());
        let mut committed_paths = Vec::new();
        for (staging, prepared) in staging_entries {
            #[cfg(test)]
            if self.rename_failure_index == Some(committed_paths.len()) {
                let committed_paths = committed_paths.clone();
                let error = ToolResult::error(format!(
                    "Error: injected multi-path commit failure for {}",
                    prepared.publication.path_str
                ));
                return if committed_paths.is_empty() {
                    error
                } else {
                    error.with_workspace_mutation_partial(committed_paths)
                };
            }
            if let Err(error) = publish_staged_file(
                staging,
                prepared.path(),
                prepared.publication.original_content_hash.as_deref(),
            ) {
                let error = ToolResult::error(error);
                return if committed_paths.is_empty() {
                    error
                } else {
                    error.with_workspace_mutation_partial(committed_paths)
                };
            }
            committed_paths.push(prepared.path().display().to_string());
            on_committed(prepared);
            let message = format!(
                "Successfully applied {} edit(s) to {}",
                prepared.edit_count, prepared.publication.path_str
            );
            messages.push(message);
        }

        ToolResult::text(if self.prepared.len() == 1 {
            messages.into_iter().next().unwrap_or_default()
        } else {
            format!(
                "Successfully applied edits to {} file(s)\n{}",
                self.prepared.len(),
                messages.join("\n")
            )
        })
        .with_workspace_mutation_applied()
    }
}

async fn multi_path_edit(
    workspace_root: &Path,
    args: &Value,
    discovery: FileDiscovery<'_>,
) -> ToolResult {
    match prepare_multi_path_edit_with_discovery(workspace_root, args, discovery).await {
        Ok(prepared) => match discovery.check_cancelled("str_replace") {
            Ok(()) => prepared.apply(),
            Err(error) => error,
        },
        Err(error) => error,
    }
}

/// Resolve each edit's effective path without copying the replacement bodies.
pub fn effective_edit_path<'a>(edit: &'a Value, top_path: Option<&'a str>) -> Option<&'a str> {
    edit.get("path")
        .and_then(Value::as_str)
        .or(top_path)
        .filter(|p| !p.trim().is_empty())
}

/// Partition a multi-file `edits` array into per-file groups.
///
/// Each edit entry may carry an optional `path`; entries without `path`
/// fall back to `top_path`. Returns `(path, scoped_edits)` pairs,
/// where each scoped edit is a map with only `old_str`/`new_str` keys.
pub fn partition_edits_by_path(
    edits: &[Value],
    top_path: Option<&str>,
) -> Result<Vec<(String, Vec<Value>)>, String> {
    let mut groups: Vec<(String, Vec<Value>)> = Vec::new();
    for (index, edit) in edits.iter().enumerate() {
        let Some(path) = effective_edit_path(edit, top_path) else {
            return Err(format!(
                "Error: str_replace edit[{index}] is missing 'path'. Provide top-level path for a same-file batch, or path inside every edit for multi-file batch mode."
            ));
        };
        let Some(edit_obj) = edit.as_object() else {
            return Err(format!(
                "Error: str_replace edit[{index}] must be an object"
            ));
        };
        let mut scoped_edit = serde_json::Map::new();
        for key in ["old_str", "new_str"] {
            if let Some(value) = edit_obj.get(key) {
                scoped_edit.insert(key.to_string(), value.clone());
            }
        }
        if let Some((_, existing)) = groups
            .iter_mut()
            .find(|(existing_path, _)| existing_path == path)
        {
            existing.push(Value::Object(scoped_edit));
        } else {
            groups.push((path.to_string(), vec![Value::Object(scoped_edit)]));
        }
    }
    Ok(groups)
}

pub fn prepare_multi_path_edit(
    workspace_root: &Path,
    args: &Value,
) -> Result<PreparedMultiPathEdit, ToolResult> {
    inline_lookup(prepare_multi_path_edit_with_discovery(
        workspace_root,
        args,
        FileDiscovery::Inline,
    ))
}

pub async fn prepare_multi_path_edit_with_discovery(
    workspace_root: &Path,
    args: &Value,
    discovery: FileDiscovery<'_>,
) -> Result<PreparedMultiPathEdit, ToolResult> {
    let args = normalize_str_replace_args(args).map_err(ToolResult::error)?;
    let top_path = args.get("path").and_then(Value::as_str);
    let edits = match args.get("edits").and_then(Value::as_array) {
        Some(edits) => edits,
        None => return Err(ToolResult::error("Error: Missing 'edits' array".into())),
    };
    if edits.is_empty() {
        return Err(ToolResult::error("Error: 'edits' array is empty".into()));
    }

    let dry_run = args
        .get("dry_run")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let allow_structural_change = args
        .get("allow_structural_change")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    let groups = partition_edits_by_path(edits, top_path).map_err(ToolResult::error)?;

    let mut prepared = Vec::with_capacity(groups.len());
    for (path, edits) in groups {
        let mut scoped = serde_json::Map::new();
        scoped.insert("path".to_string(), Value::String(path));
        scoped.insert("edits".to_string(), Value::Array(edits));
        if dry_run {
            scoped.insert("dry_run".to_string(), Value::Bool(true));
        }
        if allow_structural_change {
            scoped.insert("allow_structural_change".to_string(), Value::Bool(true));
        }
        prepared.push(
            prepare_multi_edit_with_discovery(workspace_root, &Value::Object(scoped), discovery)
                .await?,
        );
    }

    PreparedMultiPathEdit::from_authorized_edits(prepared)
}

pub fn normalize_str_replace_args(args: &Value) -> Result<Value, String> {
    let Some(input) = args.as_object() else {
        return Err("Error: str_replace arguments must be an object".to_string());
    };
    let mut out = input.clone();

    reject_unknown_fields(
        input,
        "str_replace",
        &[
            "allow_structural_change",
            "dry_run",
            "edits",
            "new_str",
            "old_str",
            "path",
            "replace_all",
        ],
    )?;

    if let Some(edits) = out.get("edits").cloned() {
        if out.contains_key("old_str") || out.contains_key("new_str") {
            return Err(
                "Error: str_replace edits mode is mutually exclusive with top-level old_str/new_str"
                    .to_string(),
            );
        }
        out.insert("edits".to_string(), normalize_edit_array(&edits)?);
    }

    Ok(Value::Object(out))
}

fn reject_unknown_fields(
    input: &serde_json::Map<String, Value>,
    context: &str,
    allowed: &[&str],
) -> Result<(), String> {
    for key in input.keys() {
        if !allowed.contains(&key.as_str()) {
            return Err(format!(
                "Error: unknown field '{key}' for {context} (valid: {})",
                allowed.join(", ")
            ));
        }
    }
    Ok(())
}

fn normalize_edit_array(value: &Value) -> Result<Value, String> {
    let Some(items) = value.as_array() else {
        return Err("Error: str_replace 'edits' must be an array".to_string());
    };
    let mut normalized = Vec::with_capacity(items.len());
    for (index, item) in items.iter().enumerate() {
        let Some(edit) = item.as_object() else {
            return Err(format!(
                "Error: str_replace edit[{index}] must be an object"
            ));
        };
        reject_unknown_fields(
            edit,
            &format!("str_replace.edits[{index}]"),
            &["new_str", "old_str", "path"],
        )?;
        normalized.push(Value::Object(edit.clone()));
    }
    Ok(Value::Array(normalized))
}

/// Fast SHA-256 hex digest for concurrent-modification detection.
/// Not security-critical — a content change within the same turn is
/// overwhelmingly a real race, not a crafted collision.
#[cfg(test)]
fn content_hash(content: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(content.as_bytes());
    format!("{:x}", hasher.finalize())
}

const TEXT_TRAILING_NEWLINE_EXTS: &[&str] = &[
    "bash", "c", "cc", "cfg", "conf", "cpp", "css", "csv", "go", "h", "hpp", "html", "java", "js",
    "jsx", "json", "jsonl", "kt", "lua", "md", "py", "rb", "rs", "sh", "sql", "toml", "ts", "tsx",
    "txt", "xml", "yaml", "yml", "zsh",
];

const BINARY_WRITE_EXTS: &[&str] = &[
    "bin", "dat", "pdf", "zip", "gz", "tar", "bz2", "xz", "7z", "rar", "exe", "dll", "so", "dylib",
    "o", "a", "lib", "wasm", "class", "pyc", "pyo", "mp3", "mp4", "avi", "mov", "wav", "flac",
    "ogg", "png", "jpg", "jpeg", "gif", "bmp", "webp", "ttf", "otf", "woff", "woff2", "eot",
    "sqlite", "db", "mdb", "ico",
];

/// Common extensionless text files that still want POSIX-style
/// trailing newlines. Matched case-insensitively on the file
/// basename. Without this, files like `Makefile` and `Dockerfile`
/// silently fell off the normalization path because
/// `path.extension()` returns `None` for them.
const TEXT_NEWLINE_BASENAMES: &[&str] = &[
    "makefile",
    "dockerfile",
    "rakefile",
    "gemfile",
    ".gitignore",
    ".gitattributes",
    ".dockerignore",
    ".editorconfig",
    ".env",
    ".bashrc",
    ".zshrc",
    ".profile",
    "license",
    "readme",
    "authors",
    "contributors",
    "changelog",
];

fn extension_lower(path: &Path) -> Option<String> {
    path.extension()
        .and_then(|ext| ext.to_str())
        .map(|ext| ext.to_ascii_lowercase())
}

fn basename_lower(path: &Path) -> Option<String> {
    path.file_name()
        .and_then(|n| n.to_str())
        .map(|n| n.to_ascii_lowercase())
}

fn should_ensure_trailing_newline(path: &Path) -> bool {
    // Extension-based classification is authoritative first: it
    // distinguishes binary (jpg, wasm) from text even when the
    // basename alone would be ambiguous.
    if let Some(ext) = extension_lower(path) {
        if BINARY_WRITE_EXTS.contains(&ext.as_str()) {
            return false;
        }
        if TEXT_TRAILING_NEWLINE_EXTS.contains(&ext.as_str()) {
            return true;
        }
    }
    // Fall back to the basename whitelist for common extensionless
    // text files. This is conservative — we don't infer from content
    // sniffing, so unknown extensions we haven't listed stay
    // unaffected.
    if let Some(base) = basename_lower(path) {
        // Match the full basename (`Makefile`) or the "leading dot"
        // form (`.gitignore`). A file path like `src/Makefile` matches
        // the basename `makefile`.
        if TEXT_NEWLINE_BASENAMES.contains(&base.as_str()) {
            return true;
        }
    }
    false
}

pub fn normalize_content_before_write(path: &Path, content: &str) -> String {
    // Normalize line endings before the trailing-newline check. Files
    // with mixed `\r\n` / `\n` are a cross-platform data-corruption
    // source: the trailing-newline check was only string-matching
    // `\n`, so a `\r\n`-terminated line "fake-passed" and the file
    // went to disk with mixed endings. Downstream diff tooling then
    // shows a spurious "everything changed" view.
    //
    // Rule: on text files we're ensuring a trailing newline for,
    // unify to LF. Binary / unknown files are passed through
    // untouched so we don't mangle content we haven't classified.
    let enforce_newline = should_ensure_trailing_newline(path);
    let mut out = if enforce_newline {
        normalize_line_endings_to_lf(content)
    } else {
        content.to_string()
    };
    if enforce_newline && !out.is_empty() && !out.ends_with('\n') {
        out.push('\n');
    }
    out
}

pub fn write_file_desired_state_identity(
    _workspace_root: &Path,
    args: &Value,
) -> Option<crate::workspace_observation::WorkspaceFileStateIdentity> {
    let path = Path::new(args.get("path")?.as_str()?);
    let content = normalize_content_before_write(path, args.get("content")?.as_str()?);
    Some(crate::workspace_observation::workspace_file_state_identity(
        content.as_bytes(),
    ))
}

/// Convert `\r\n` pairs to `\n`. Standalone `\r` (old Mac endings)
/// is also folded to `\n`. Idempotent — `\n\n` stays `\n\n`.
fn normalize_line_endings_to_lf(s: &str) -> String {
    // Fast path: ASCII `\n`-only content is returned without
    // allocation when no `\r` appears.
    if !s.contains('\r') {
        return s.to_string();
    }
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\r' {
            // `\r\n` → `\n`. Lone `\r` → `\n`.
            if chars.peek() == Some(&'\n') {
                chars.next();
            }
            out.push('\n');
        } else {
            out.push(c);
        }
    }
    out
}

pub fn file_content_sha256(path: &Path) -> std::io::Result<[u8; 32]> {
    let mut file = open_regular_file(path)?;
    let mut hasher = Sha256::new();
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            return Ok(hasher.finalize().into());
        }
        hasher.update(&buffer[..read]);
    }
}

fn sha256_digest_of_existing_file(path: &Path) -> Option<String> {
    file_content_sha256(path).ok().map(hex::encode)
}

fn verify_expected_original_hash(
    path: &Path,
    expected_original_hash: Option<&str>,
) -> Result<(), String> {
    let Some(expected) = expected_original_hash else {
        return match std::fs::symlink_metadata(path) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Ok(_) => Err(format!(
                "Error: File {} appeared after preparation. Re-read the file and retry.",
                path.display()
            )),
            Err(error) => Err(format!(
                "Error: Cannot verify missing file {} before commit: {error}",
                path.display()
            )),
        };
    };
    let Some(current) = sha256_digest_of_existing_file(path) else {
        return Err(format!(
            "Error: Cannot verify that file {path} is unchanged before commit. Re-read the file content and retry.",
            path = path.display()
        ));
    };
    if current != expected {
        return Err(format!(
            "Error: File {path} was modified since it was read (hash mismatch). \
             Expected {expected}, found {current}. Re-read the file content and retry.",
            path = path.display()
        ));
    }
    Ok(())
}

/// Stage exact prepared bytes beside the target using exclusive creation.
/// Preserve existing permissions; new files use the normal creation mode/umask.
fn stage_file(path: &Path, content: &[u8]) -> Result<tempfile::NamedTempFile, String> {
    let mut builder = tempfile::Builder::new();
    builder.prefix(".astra-tmp.");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(std::fs::Permissions::from_mode(0o666));
    }
    let mut staging = builder
        .tempfile_in(path.parent().unwrap_or_else(|| Path::new(".")))
        .map_err(|error| format!("Error: Cannot stage write for {}: {error}", path.display()))?;
    match std::fs::metadata(path) {
        Ok(metadata) => staging
            .as_file()
            .set_permissions(metadata.permissions())
            .map_err(|error| format!("Error: Cannot preserve file permissions: {error}"))?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            return Err(format!(
                "Error: Cannot inspect target before staging: {error}"
            ));
        }
    }
    staging
        .write_all(content)
        .map_err(|error| format!("Error: Cannot stage write for {}: {error}", path.display()))?;
    Ok(staging)
}

/// Revalidate immediately before publication, within the caller's workspace
/// lease. This is not a filesystem compare-and-swap against external writers.
/// A new target uses no-clobber publication even if it appears after the check.
fn publish_staged_file(
    staging: tempfile::NamedTempFile,
    path: &Path,
    expected_original_hash: Option<&str>,
) -> Result<(), String> {
    verify_expected_original_hash(path, expected_original_hash)?;
    let publication = if expected_original_hash.is_some() {
        staging.persist(path)
    } else {
        staging.persist_noclobber(path)
    };
    publication
        .map(|_| ())
        .map_err(|error| format!("Error: Cannot commit write for {}: {error}", path.display()))
}

/// Publish bytes only if the current file still matches the expected digest.
/// `None` requires the target to be absent and uses no-clobber publication.
pub fn write_file_atomic(
    path: &Path,
    content: &[u8],
    expected_original_hash: Option<&str>,
) -> Result<(), String> {
    verify_expected_original_hash(path, expected_original_hash)?;
    publish_staged_file(stage_file(path, content)?, path, expected_original_hash)
}

/// The directory in which a committed edit was made. The path is only a
/// lookup label; the identity must still match when a journal is restored.
#[cfg(unix)]
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct FileParentBinding {
    path: PathBuf,
    device: u64,
    inode: u64,
    created: Option<std::time::SystemTime>,
}

#[cfg(unix)]
pub fn capture_file_parent(path: &Path) -> std::io::Result<FileParentBinding> {
    use std::os::unix::fs::MetadataExt;
    let parent = path
        .parent()
        .ok_or_else(|| std::io::Error::other("file has no parent directory"))?
        .canonicalize()?;
    let filesystem = astra_sandbox::open_filesystem_root()?;
    let relative = parent
        .strip_prefix("/")
        .map_err(|_| std::io::Error::other("file parent is not absolute"))?;
    let metadata = astra_sandbox::open_directory_beneath(&filesystem, relative)?.metadata()?;
    Ok(FileParentBinding {
        path: parent,
        device: metadata.dev(),
        inode: metadata.ino(),
        created: metadata.created().ok(),
    })
}

/// Restore relative to the originally recorded directory, without following a
/// substituted parent or final symlink. The byte comparison detects existing
/// conflicts; as with ordinary file writes, it is not a CAS against unrelated
/// processes that write concurrently with publication.
#[cfg(unix)]
pub fn restore_file_in_bound_parent(
    binding: &FileParentBinding,
    path: &Path,
    expected: Option<&[u8]>,
    replacement: Option<&[u8]>,
) -> std::io::Result<()> {
    use std::os::unix::fs::MetadataExt;

    let filesystem = astra_sandbox::open_filesystem_root()?;
    let relative = binding
        .path
        .strip_prefix("/")
        .map_err(|_| std::io::Error::other("recorded parent is not absolute"))?;
    let parent = astra_sandbox::open_directory_beneath(&filesystem, relative)?;
    let metadata = parent.metadata()?;
    if metadata.dev() != binding.device
        || metadata.ino() != binding.inode
        || binding
            .created
            .is_some_and(|created| metadata.created().ok() != Some(created))
    {
        return Err(std::io::Error::other(
            "file parent changed since the recorded edit",
        ));
    }
    restore_file_in_open_parent(&parent, path, expected, replacement)
}

/// Restore through an already bound directory; compare before publication so
/// a later edit is not knowingly replaced. This is not an OS-level CAS.
#[cfg(unix)]
pub fn restore_file_in_open_parent(
    parent: &std::fs::File,
    path: &Path,
    expected: Option<&[u8]>,
    replacement: Option<&[u8]>,
) -> std::io::Result<()> {
    use std::ffi::CString;
    use std::os::fd::{AsRawFd, FromRawFd};
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::MetadataExt;

    let name = path
        .file_name()
        .ok_or_else(|| std::io::Error::other("file has no name"))?;
    let name = CString::new(name.as_bytes())
        .map_err(|_| std::io::Error::other("file name contains NUL"))?;

    let check = || -> std::io::Result<Option<std::fs::Permissions>> {
        let fd = unsafe {
            libc::openat(
                parent.as_raw_fd(),
                name.as_ptr(),
                libc::O_RDONLY | libc::O_CLOEXEC | libc::O_NOFOLLOW | libc::O_NONBLOCK,
            )
        };
        if fd < 0 {
            let error = std::io::Error::last_os_error();
            return if error.kind() == std::io::ErrorKind::NotFound && expected.is_none() {
                Ok(None)
            } else {
                Err(error)
            };
        }
        let mut file = unsafe { std::fs::File::from_raw_fd(fd) };
        let metadata = file.metadata()?;
        if !metadata.is_file() {
            return Err(std::io::Error::other(
                "file changed since the recorded edit",
            ));
        }
        if metadata.nlink() != 1 {
            return Err(std::io::Error::other(
                "file has multiple links; rollback was not applied",
            ));
        }
        let Some(expected) = expected else {
            return Err(std::io::Error::other(
                "file changed since the recorded edit",
            ));
        };
        if metadata.len() != expected.len() as u64 {
            return Err(std::io::Error::other(
                "file changed since the recorded edit",
            ));
        }
        let mut buffer = [0u8; 8192];
        for expected_chunk in expected.chunks(buffer.len()) {
            file.read_exact(&mut buffer[..expected_chunk.len()])?;
            if &buffer[..expected_chunk.len()] != expected_chunk {
                return Err(std::io::Error::other(
                    "file changed since the recorded edit",
                ));
            }
        }
        if file.read(&mut buffer[..1])? != 0 {
            return Err(std::io::Error::other(
                "file changed since the recorded edit",
            ));
        }
        Ok(Some(metadata.permissions()))
    };

    let permissions = check()?;
    let Some(content) = replacement else {
        if expected.is_some()
            && unsafe { libc::unlinkat(parent.as_raw_fd(), name.as_ptr(), 0) } != 0
        {
            return Err(std::io::Error::last_os_error());
        }
        return Ok(());
    };

    let temp_name = CString::new(format!(".astra-rollback-{}", uuid::Uuid::new_v4().simple()))
        .expect("generated file name contains no NUL");
    let fd = unsafe {
        libc::openat(
            parent.as_raw_fd(),
            temp_name.as_ptr(),
            libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_CLOEXEC | libc::O_NOFOLLOW,
            // A deleted source has no remaining mode to copy. Keep its
            // restored contents private instead of widening permissions.
            0o600,
        )
    };
    if fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    struct RemoveTemp<'a> {
        parent: &'a std::fs::File,
        name: &'a CString,
    }
    impl Drop for RemoveTemp<'_> {
        fn drop(&mut self) {
            unsafe { libc::unlinkat(self.parent.as_raw_fd(), self.name.as_ptr(), 0) };
        }
    }
    let _remove_temp = RemoveTemp {
        parent,
        name: &temp_name,
    };
    let mut staged = unsafe { std::fs::File::from_raw_fd(fd) };
    if let Some(permissions) = permissions {
        staged.set_permissions(permissions)?;
    }
    staged.write_all(content)?;
    check()?;
    let result = unsafe {
        if expected.is_some() {
            libc::renameat(
                parent.as_raw_fd(),
                temp_name.as_ptr(),
                parent.as_raw_fd(),
                name.as_ptr(),
            )
        } else {
            libc::linkat(
                parent.as_raw_fd(),
                temp_name.as_ptr(),
                parent.as_raw_fd(),
                name.as_ptr(),
                0,
            )
        }
    };
    if result != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

fn validate_structural_edit(
    path: &Path,
    original: &str,
    updated: &str,
    old_str: &str,
    new_str: &str,
) -> Result<(), String> {
    let Some(lang) = crate::code_intel::detect_language(path) else {
        return Ok(());
    };

    if comment_line_count(new_str) < comment_line_count(old_str) {
        return Err(format!(
            "Error: structural validation rejected edit to {}: replacement removes comment/doc-comment lines. If this is intentional, retry with allow_structural_change=true.",
            path.display()
        ));
    }

    let Some(original_has_error) = tree_sitter_has_error(original, lang) else {
        return Ok(());
    };
    if original_has_error {
        return Ok(());
    }
    if tree_sitter_has_error(updated, lang).unwrap_or(false) {
        return Err(format!(
            "Error: structural validation rejected edit to {}: updated file has syntax errors. If this is intentional, retry with allow_structural_change=true.",
            path.display()
        ));
    }
    Ok(())
}

/// Count lines that look like **documentation** (not ordinary code
/// comments). Intentionally conservative — the caller uses this to
/// flag edits that strip out documentation the author likely wants
/// to keep. The old implementation also matched any `#`-prefixed
/// line, which mistakenly fired on Python `#!/usr/bin/env python`
/// shebangs, `# coding: utf-8` pragmas, Python commented-out code,
/// shell scripts, TOML section headers (`[deps]` is obviously not a
/// comment but `# comment` in toml looks like one), etc. — too broad
/// to be signal, so edits that intentionally refactored out dead `#`
/// lines got rejected.
///
/// New rule: only count doc-comments and multi-line
/// doc blocks — the stuff an IDE hover or rustdoc/jsdoc picks up.
fn comment_line_count(s: &str) -> usize {
    s.lines()
        .filter(|line| {
            let trimmed = line.trim_start();
            // Rust doc comments.
            trimmed.starts_with("///")
                || trimmed.starts_with("//!")
                // JSDoc / Doxygen / Rust module-level block doc.
                || trimmed.starts_with("/**")
                || trimmed.starts_with("/*!")
                // Continuation lines of a block doc comment ("* …").
                // Scoped enough to not collide with plain prose or
                // markdown bullets (those are typically `-` / `+`
                // inside code here, not ` * `).
                || trimmed.starts_with("* ")
                || trimmed == "*/"
                // Python / TypeScript / Markdown triple-quoted
                // docstring delimiters. One-sided match is OK for a
                // loss count; the caller just compares old vs new.
                || trimmed.starts_with("\"\"\"")
                || trimmed.starts_with("'''")
        })
        .count()
}

fn tree_sitter_has_error(source: &str, lang: crate::code_intel::Language) -> Option<bool> {
    let mut parser = tree_sitter::Parser::new();
    let language = match lang {
        crate::code_intel::Language::Rust => tree_sitter_rust::LANGUAGE.into(),
        crate::code_intel::Language::Python => tree_sitter_python::LANGUAGE.into(),
        crate::code_intel::Language::TypeScript | crate::code_intel::Language::JavaScript => {
            tree_sitter_typescript::LANGUAGE_TYPESCRIPT.into()
        }
        crate::code_intel::Language::Go => tree_sitter_go::LANGUAGE.into(),
        crate::code_intel::Language::Java => tree_sitter_java::LANGUAGE.into(),
        crate::code_intel::Language::C | crate::code_intel::Language::Cpp => {
            tree_sitter_cpp::LANGUAGE.into()
        }
        crate::code_intel::Language::Ruby => tree_sitter_ruby::LANGUAGE.into(),
    };
    parser.set_language(&language).ok()?;
    parser
        .parse(source, None)
        .map(|tree| tree.root_node().has_error())
}

/// Build a structured error message for failed str_replace lookups.
///
/// Output is intentionally compact: WHAT/WHY/NEXT banner plus structured
/// boolean signals (whitespace_normalized_match, first_line_at_lines,
/// individual_line_match_ratio). It does NOT echo file content — the prior
/// `read_file` tool_result is still in the prompt and is the source of truth.
/// Echoing nearby lines wastes tokens, breaks prompt-cache prefix matching
/// (the echoed window depends on per-call old_str), and encourages the model
/// to retry by re-emitting the full new_str instead of fixing the anchor.
fn str_replace_not_found_hint(path_str: &str, content: &str, old_str: &str) -> String {
    str_replace_not_found_hint_with_what(
        format!("old_str not found in {path_str}."),
        content,
        old_str,
    )
}

fn str_replace_not_found_hint_for_edit(
    path_str: &str,
    content: &str,
    old_str: &str,
    edit_index: usize,
) -> String {
    str_replace_not_found_hint_with_what(
        format!("edit[{edit_index}] old_str not found in {path_str}."),
        content,
        old_str,
    )
}

pub fn str_replace_not_found_hint_with_what(what: String, content: &str, old_str: &str) -> String {
    let lines: Vec<&str> = content.lines().collect();
    let old_lines: Vec<&str> = old_str.lines().collect();
    let mut msg = str_replace_fail(
        &what,
        "The exact byte sequence does not appear in the current file content (whitespace, indentation, or quote style may differ; or the file changed since you last read it).",
        "Do NOT blindly retry with the same old_str. Re-read the file first with read_file (targeted range if the file is large), then copy the exact current bytes into old_str and retry str_replace.",
    );
    msg.push('\n');

    let normalized_old = normalize_ws(old_str);
    let normalized_content = normalize_ws(content);
    if normalized_content.contains(&normalized_old) {
        msg.push_str("whitespace_normalized_match: true (check indentation/trailing whitespace)\n");
        if let Some(first_line) = old_lines.first() {
            let normalized_first = normalize_ws(first_line);
            for (idx, line) in lines.iter().enumerate() {
                if normalize_ws(line) == normalized_first {
                    msg.push_str(&format!("first_line_at: L{}\n", idx + 1));
                    break;
                }
            }
        }
        return msg;
    }

    let mut has_specific_hint = false;
    if let Some(first_line) = old_lines.first() {
        let needle = first_line.trim();
        if !needle.is_empty() {
            let mut matches = Vec::new();
            for (idx, line) in lines.iter().enumerate() {
                if line.trim() == needle || line.contains(needle) {
                    matches.push(idx + 1);
                    if matches.len() >= 5 {
                        break;
                    }
                }
            }
            if !matches.is_empty() {
                has_specific_hint = true;
                msg.push_str(&format!("first_line_at: {matches:?}\n"));
            }
        }
    }

    if old_lines.len() > 1 {
        let file_line_set: std::collections::HashSet<&str> =
            lines.iter().map(|l| l.trim()).collect();
        let matching_count = old_lines
            .iter()
            .filter(|old_line| {
                let trimmed = old_line.trim();
                !trimmed.is_empty() && file_line_set.contains(trimmed)
            })
            .count();
        if matching_count > 0 {
            has_specific_hint = true;
            msg.push_str(&format!(
                "individual_line_match_ratio: {matching_count}/{}\n",
                old_lines.len()
            ));
        }
    }

    if !has_specific_hint {
        msg.push_str("no_partial_match: true (old_str doesn't appear under any normalization)\n");
    }
    msg
}

fn unified_diff(old_content: &str, new_content: &str, path_str: &str) -> String {
    format!(
        "[DRY RUN] Preview of changes (not applied):\n{}",
        unified_diff_raw(old_content, new_content, Path::new(path_str))
    )
}

/// Diff body shared by previews and receipts; never reads or authorizes paths.
/// Myers has a computation deadline rather than a quadratic LCS allocation.
pub fn unified_diff_raw(old_content: &str, new_content: &str, path: &Path) -> String {
    let filename = path
        .file_name()
        .map(|name| name.to_string_lossy())
        .unwrap_or_else(|| "file".into());
    if old_content == new_content {
        return format!("--- a/{filename}\n+++ b/{filename}\n(no changes)\n");
    }
    let diff = similar::TextDiff::configure()
        .timeout(std::time::Duration::from_millis(20))
        .diff_lines(old_content, new_content);
    let mut bytes = vec![0; 64 * 1024];
    let mut output = std::io::Cursor::new(bytes.as_mut_slice());
    let truncated = diff
        .unified_diff()
        .context_radius(3)
        .header(&format!("a/{filename}"), &format!("b/{filename}"))
        .to_writer(&mut output)
        .is_err();
    let written = output.position() as usize;
    bytes.truncate(written);
    if let Err(error) = std::str::from_utf8(&bytes) {
        bytes.truncate(error.valid_up_to());
    }
    let mut rendered = String::from_utf8(bytes).expect("diff inputs and headers are UTF-8");
    if truncated {
        rendered.push_str("\n... (diff preview truncated; not an applicable patch)\n");
    }
    rendered
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[cfg(unix)]
    thread_local! {
        pub(super) static REPLACE_BEFORE_OPEN: std::cell::Cell<Option<PathBuf>> = const { std::cell::Cell::new(None) };
    }

    #[cfg(unix)]
    #[test]
    fn regular_file_swapped_for_fifo_between_metadata_and_open() {
        use std::os::unix::fs::FileTypeExt;
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("target");
        let pipe = dir.path().join("pipe");
        std::fs::write(&path, "ordinary").unwrap();
        nix::unistd::mkfifo(&pipe, nix::sys::stat::Mode::S_IRWXU).unwrap();

        // No writer exists. A blocking open would hang before handle validation.
        let (tx, rx) = std::sync::mpsc::channel();
        let target = path.clone();
        let worker = std::thread::spawn(move || {
            REPLACE_BEFORE_OPEN.set(Some(pipe));
            tx.send(open_regular_file(&target)).unwrap();
        });
        let error = rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("open waited for a FIFO writer")
            .unwrap_err();
        worker.join().unwrap();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
        assert!(path.metadata().unwrap().file_type().is_fifo());
    }

    #[cfg(unix)]
    #[test]
    fn rollback_refuses_a_large_replacement_without_changing_it() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("file");
        std::fs::write(&path, b"edited").unwrap();
        let binding = capture_file_parent(&path).unwrap();
        // A sparse file exercises a large size mismatch without writing it.
        let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        file.set_len(256 * 1024 * 1024).unwrap();
        drop(file);
        let result =
            restore_file_in_bound_parent(&binding, &path, Some(b"edited"), Some(b"before"));
        assert!(result.is_err());
        assert_eq!(std::fs::metadata(&path).unwrap().len(), 256 * 1024 * 1024);
    }

    #[test]
    fn pure_single_edit_rejections_report_no_execution_before_target_access() {
        let directory = TempDir::new().unwrap();
        // A nonexistent target proves rejection does not depend on preimage I/O.
        for args in [
            serde_json::json!({"path":"missing.txt", "old_str":"same", "new_str":"same"}),
            serde_json::json!({"path":"missing.txt", "old_str":"", "new_str":"after"}),
            serde_json::json!({"path":"missing.txt", "old_str":"before"}),
            serde_json::json!({"path":"missing.txt", "old_str":"before", "new_str":"after", "edits":[]}),
        ] {
            let result = str_replace(directory.path(), &args);
            if args.get("old_str") == args.get("new_str") {
                let original = replacement_arguments(&args).err().unwrap();
                assert_eq!(result.output, original.output);
                assert_eq!(
                    result.metadata.as_ref().unwrap()["recovery_evidence"],
                    original.metadata.as_ref().unwrap()["recovery_evidence"]
                );
            }
            assert!(result.is_error, "{result:?}");
            let fields = result.metadata.unwrap();
            assert_eq!(fields["execution_started"], false);
            assert_eq!(fields["execution_fact"], "not_executed");
            assert_eq!(fields["disposition"], "rejected");
            assert_eq!(
                fields["error_kind"],
                astra_core::ErrorKind::ToolInvalidArgs.as_str()
            );
            assert!(!directory.path().join("missing.txt").exists());
        }
    }

    #[test]
    fn post_read_edit_failure_does_not_claim_execution_never_started() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("f.txt");
        std::fs::write(&path, "before\n").unwrap();
        let unreadable = str_replace(
            directory.path(),
            &serde_json::json!({
                "path":"missing.txt", "old_str":"before", "new_str":"after"
            }),
        );
        assert!(unreadable.is_error);
        assert_ne!(
            unreadable
                .metadata
                .as_ref()
                .and_then(|m| m.get("execution_fact")),
            Some(&serde_json::json!("not_executed"))
        );
        let result = str_replace(
            directory.path(),
            &serde_json::json!({
                "path":"f.txt", "old_str":"absent", "new_str":"after"
            }),
        );
        assert!(result.is_error);
        assert_ne!(
            result
                .metadata
                .as_ref()
                .and_then(|m| m.get("execution_fact")),
            Some(&serde_json::json!("not_executed"))
        );
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "before\n");
        let result = str_replace(
            directory.path(),
            &serde_json::json!({
                "path":"f.txt", "old_str":"before", "new_str":"after"
            }),
        );
        assert!(!result.is_error, "{}", result.output);
        assert_eq!(std::fs::read_to_string(path).unwrap(), "after\n");
    }

    #[test]
    fn prepared_existing_publications_do_not_recreate_removed_parent_directories() {
        let directory = TempDir::new().unwrap();
        let parent = directory.path().join("parent");
        std::fs::create_dir(&parent).unwrap();
        let path = parent.join("f.txt");
        std::fs::write(&path, "before\n").unwrap();
        let single = prepare_str_replace(
            directory.path(),
            &serde_json::json!({
                "path":"parent/f.txt", "old_str":"before", "new_str":"after"
            }),
        )
        .unwrap();
        let batch = prepare_multi_edit(
            directory.path(),
            &serde_json::json!({
                "path":"parent/f.txt", "edits":[{"old_str":"before", "new_str":"after"}]
            }),
        )
        .unwrap();
        let write = prepare_write_file(
            directory.path(),
            &serde_json::json!({
                "path":"parent/f.txt", "content":"after\n"
            }),
        )
        .unwrap();
        std::fs::remove_file(&path).unwrap();
        std::fs::remove_dir(&parent).unwrap();
        for result in [single.apply(), batch.apply(), write.apply()] {
            assert!(result.is_error, "{}", result.output);
            assert!(!parent.exists());
        }
    }

    #[test]
    fn batch_ambiguous_anchor_preserves_caller_recovery_facts() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("f.txt");
        std::fs::write(&path, "same same\n").unwrap();
        let result = str_replace(
            directory.path(),
            &serde_json::json!({
                "path":"f.txt", "edits":[{"old_str":"same", "new_str":"changed"}]
            }),
        );
        assert!(result.is_error);
        let metadata = result.metadata.unwrap();
        let evidence: astra_core::ToolFailureEvidence =
            serde_json::from_value(metadata["recovery_evidence"].clone()).unwrap();
        assert_eq!(
            evidence.recovery_actions,
            vec![astra_core::ToolRecoveryAction::CorrectArguments]
        );
        assert_eq!(metadata["workspace_mutation_applied"], false);
        assert_eq!(std::fs::read_to_string(path).unwrap(), "same same\n");
    }

    #[test]
    fn batch_fuzzy_regions_follow_length_changes_and_allow_independent_edits() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("f.txt");
        let before =
            "prefix-original\nfn f() {\n    let value = 1;\n}\nfn g() {\n    let value = 1;\n}\n";
        let f_anchor = "fn f() {\n  let value = 1;\n}";
        let f_replacement = "fn f() {\n  let value = 2;\n}";
        for prefix in ["x", "prefix-expanded-with-more-bytes-than-original"] {
            for stale in [false, true] {
                std::fs::write(&path, before).unwrap();
                let last = if stale {
                    serde_json::json!({"old_str":f_anchor, "new_str":"fn f() {\n  let value = 3;\n}"})
                } else {
                    serde_json::json!({"old_str":"fn g() {\n  let value = 1;\n}", "new_str":"fn g() {\n  let value = 3;\n}"})
                };
                let result = str_replace(
                    directory.path(),
                    &serde_json::json!({
                        "path":"f.txt", "edits":[
                            {"old_str":f_anchor, "new_str":f_replacement},
                            {"old_str":"prefix-original", "new_str":prefix},
                            last
                        ]
                    }),
                );
                let actual = std::fs::read_to_string(&path).unwrap();
                if stale {
                    assert!(result.is_error, "{}", result.output);
                    assert!(result.output.contains("overlaps"), "{}", result.output);
                    assert_eq!(actual, before);
                } else {
                    assert!(!result.is_error, "{}", result.output);
                    assert_eq!(
                        actual,
                        format!("{prefix}\n{f_replacement}\nfn g() {{\n  let value = 3;\n}}\n")
                    );
                }
            }
        }
    }

    #[test]
    fn batch_rejects_stale_fuzzy_reuse_without_publishing_first_edit() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("f.txt");
        let before = "fn f() {\n    let value = 1;\n}\n";
        std::fs::write(&path, before).unwrap();
        let anchor = "fn f() {\n  let value = 1;\n}";
        let result = str_replace(
            directory.path(),
            &serde_json::json!({
                "path":"f.txt", "edits":[
                    {"old_str":anchor, "new_str":"fn f() {\n  let value = 2;\n}"},
                    {"old_str":anchor, "new_str":"fn f() {\n  let value = 3;\n}"}
                ]
            }),
        );
        assert!(result.is_error, "{}", result.output);
        assert!(result.output.contains("overlaps"), "{}", result.output);
        assert_eq!(std::fs::read_to_string(path).unwrap(), before);
    }

    #[test]
    fn replacement_shapes_reject_ambiguous_quote_normalized_anchors_without_commit() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("f.txt");
        let before = "begin\n“a”\nend\nbegin\n“a“\nend\n";
        std::fs::write(&path, before).unwrap();
        let edit =
            serde_json::json!({"old_str":"begin\n\"a\"\nend", "new_str":"begin\n\"b\"\nend"});
        for arguments in [
            serde_json::json!({"path":"f.txt", "old_str":edit["old_str"], "new_str":edit["new_str"]}),
            serde_json::json!({"path":"f.txt", "edits":[edit]}),
        ] {
            let result = str_replace(directory.path(), &arguments);
            assert!(result.is_error, "{}", result.output);
            assert!(result.output.contains("2 times"), "{}", result.output);
            assert_eq!(std::fs::read_to_string(&path).unwrap(), before);
        }
    }

    #[test]
    fn invalid_edit_arguments_are_rejected_before_target_resolution() {
        let directory = TempDir::new().unwrap();
        let single = prepare_str_replace(
            directory.path(),
            &serde_json::json!({
                "path":"missing.txt", "old_str":"", "new_str":"replacement"
            }),
        )
        .unwrap_err();
        assert!(single.output.contains("old_str"), "{}", single.output);
        let batch = prepare_multi_edit(
            directory.path(),
            &serde_json::json!({
                "path":"missing.txt", "edits":[]
            }),
        )
        .unwrap_err();
        assert!(batch.output.contains("array is empty"), "{}", batch.output);
        assert!(!directory.path().join("missing.txt").exists());
    }

    #[test]
    fn single_and_batch_quote_normalized_edits_preserve_identical_bytes() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("quotes.txt");
        let before = "say “hello”\n".to_owned();
        let single = PreparedStrReplace::from_authorized_preimage(
            path.clone(), before.clone(),
            &serde_json::json!({"path":"quotes.txt", "old_str":"say \"hello\"", "new_str":"say \"bye\""}),
        ).unwrap();
        let batch = PreparedMultiEdit::from_authorized_preimage(
            path, before,
            &serde_json::json!({"path":"quotes.txt", "edits":[{"old_str":"say \"hello\"", "new_str":"say \"bye\""}]}),
        ).unwrap();
        assert_eq!(single.new_content_bytes(), "say “bye”\n".as_bytes());
        assert_eq!(batch.new_content_bytes(), single.new_content_bytes());
    }

    #[test]
    fn authorized_edit_preimages_do_not_read_or_overwrite_changed_targets() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("captured.txt");
        let single = PreparedStrReplace::from_authorized_preimage(
            path.clone(),
            "before\n".into(),
            &serde_json::json!({"path":"captured.txt", "old_str":"before", "new_str":"after"}),
        )
        .unwrap();
        let batch = PreparedMultiEdit::from_authorized_preimage(
            path.clone(),
            "before\n".into(),
            &serde_json::json!({"path":"captured.txt", "edits":[{"old_str":"before", "new_str":"after"}]}),
        ).unwrap();
        assert!(!path.exists());
        assert_eq!(single.new_content_bytes(), batch.new_content_bytes());
        std::fs::write(&path, "concurrent\n").unwrap();
        assert!(single.apply().is_error);
        assert!(batch.apply().is_error);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "concurrent\n");
    }

    #[test]
    fn format_file_size_mb_shows_fractional_for_small_files() {
        // 500 KB → should show "0.5 MB", NOT "0 MB" (integer division bug)
        assert_eq!(format_file_size_mb(500 * 1024), "0.5 MB");
        // 1 byte over 10MB → should show "10.0 MB", NOT "10 MB"
        assert_eq!(format_file_size_mb(10 * 1024 * 1024 + 1), "10.0 MB");
        // exactly 10MB
        assert_eq!(format_file_size_mb(10 * 1024 * 1024), "10.0 MB");
        // 0 bytes
        assert_eq!(format_file_size_mb(0), "0.0 MB");
        // 15.3 MB
        assert_eq!(format_file_size_mb(15 * 1024 * 1024 + 307_200), "15.3 MB");
    }

    #[test]
    fn read_file_basic() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("test.txt"), "line1\nline2\nline3").unwrap();
        let args = serde_json::json!({"path": "test.txt"});
        let result = read_file(tmp.path(), &args);
        assert!(!result.is_error);
        assert!(result.output.contains("1\tline1"));
        assert!(result.output.contains("3\tline3"));
    }

    #[test]
    fn read_file_checks_the_real_tool_result_store() {
        use astra_services::SessionArtifactStore;
        let tmp = TempDir::new().unwrap();
        let sessions = tmp.path().join(".astra/sessions");
        let _guard = astra_services::session_journal::JournalDirGuard::new(&sessions);
        let artifact = astra_services::local_session_artifact_store()
            .session_path("session-1", "tool-results/call_abc.txt")
            .unwrap();
        std::fs::create_dir_all(artifact.parent().unwrap()).unwrap();
        std::fs::write(&artifact, "child output").unwrap();

        let result = read_file(tmp.path(), &serde_json::json!({"path": artifact}));

        assert!(result.is_error);
        assert!(
            result
                .output
                .contains("runtime-owned tool-result artifacts"),
            "{}",
            result.output
        );
        assert!(result.output.contains("agent_fanout(action='get_results'"));
        let handle = read_file(
            tmp.path(),
            &serde_json::json!({"path": "artifact://session/tool-result/result_example"}),
        );
        assert!(handle.is_error && handle.output.contains("introspect"));

        let other = astra_services::local_session_artifact_store()
            .session_path_for_owner(
                &astra_services::session_artifact_store::OwnerScope::user("other-user").unwrap(),
                "session-1",
                "tool-results/other.txt",
            )
            .unwrap();
        std::fs::create_dir_all(other.parent().unwrap()).unwrap();
        std::fs::write(&other, "another owner's result").unwrap();
        let foreign = read_file(tmp.path(), &serde_json::json!({"path": other}));
        assert!(foreign.is_error && foreign.output.contains("introspect"));

        #[cfg(unix)]
        {
            let alias = tmp.path().join("alias.txt");
            std::os::unix::fs::symlink(&artifact, &alias).unwrap();
            let aliased = read_file(tmp.path(), &serde_json::json!({"path": alias}));
            assert!(aliased.is_error, "{aliased:?}");
            assert!(
                aliased
                    .output
                    .contains("runtime-owned tool-result artifacts")
            );
        }

        let ordinary = tmp
            .path()
            .join("fixtures/.astra/sessions/session-1/tool-results/call_abc.txt");
        std::fs::create_dir_all(ordinary.parent().unwrap()).unwrap();
        std::fs::write(&ordinary, "workspace fixture").unwrap();
        let result = read_file(tmp.path(), &serde_json::json!({"path": ordinary}));
        assert!(!result.is_error, "{}", result.output);
        assert!(result.output.contains("workspace fixture"));
    }

    #[test]
    fn read_file_rejects_unknown_fields_before_missing_path() {
        let tmp = TempDir::new().unwrap();
        let result = read_file(
            tmp.path(),
            &serde_json::json!({
                "file": "test.txt",
                "start_line": 1,
                "end_line": 300
            }),
        );

        assert!(result.is_error);
        assert!(
            result.output.contains("unknown field `file`"),
            "{:?}",
            result.output
        );
        assert!(
            result.output.contains("Valid fields: path"),
            "{:?}",
            result.output
        );
        assert!(
            result.output.contains("Use `path` for the file path"),
            "{:?}",
            result.output
        );
        assert!(
            !result.output.contains("Missing 'path'"),
            "unknown-field contract should fire before legacy missing-path text: {}",
            result.output
        );
    }

    #[tokio::test]
    async fn read_file_missing_in_existing_directory_keeps_the_original_failure() {
        let tmp = TempDir::new().unwrap();
        std::fs::create_dir(tmp.path().join("active")).unwrap();
        std::fs::write(tmp.path().join("report.log"), "stale").unwrap();
        std::fs::write(tmp.path().join("active/other.log"), "unrelated").unwrap();
        let args = serde_json::json!({"path":"active/report.log"});
        let result = read_file(tmp.path(), &args);
        assert!(result.is_error);
        assert_eq!(result.metadata.unwrap()["error_kind"], "tool_not_found");
        assert!(result.output.contains("active/report.log"));
        assert!(
            !result.output.contains("canonical_candidates"),
            "{}",
            result.output
        );

        let cancel = CancellationToken::new();
        cancel.cancel();
        let result =
            read_file_with_discovery(tmp.path(), &args, FileDiscovery::Cooperative(Some(&cancel)))
                .await;
        assert!(result.is_error);
        assert!(
            result.output.to_lowercase().contains("cancel"),
            "{}",
            result.output
        );
    }

    #[test]
    fn read_file_missing_path_returns_structured_canonical_candidates() {
        let tmp = TempDir::new().unwrap();
        let current = tmp.path().join("crates/runtime/src/server");
        std::fs::create_dir_all(&current).unwrap();
        std::fs::write(current.join("header_utils.rs"), "pub fn header() {}\n").unwrap();

        let result = read_file(
            tmp.path(),
            &serde_json::json!({"path": "old/workspace/src/server/header_utils.rs"}),
        );

        assert!(result.is_error);
        assert!(
            result.output.contains("PATH_RESOLUTION_FAILED"),
            "{}",
            result.output
        );
        assert!(result.output.contains("No file operation was performed"));
        assert!(
            result
                .output
                .contains("crates/runtime/src/server/header_utils.rs"),
            "{}",
            result.output
        );
        assert!(
            !result.output.contains("Cannot read file"),
            "missing path should fail before OS read: {}",
            result.output
        );
    }

    #[test]
    fn read_file_with_range() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("test.txt"), "a\nb\nc\nd").unwrap();
        let args = serde_json::json!({"path": "test.txt", "start_line": 2, "end_line": 3});
        let result = read_file(tmp.path(), &args);
        assert!(result.output.contains("2\tb"));
        assert!(result.output.contains("3\tc"));
        assert!(!result.output.contains("1\ta"));
    }

    #[test]
    fn ranged_read_reports_the_last_complete_delivered_source_line() {
        let tmp = TempDir::new().unwrap();
        let content = (1..=600)
            .map(|line| format!("line-{line} {}", "界".repeat(45)))
            .collect::<Vec<_>>()
            .join("\n");
        std::fs::write(tmp.path().join("unicode.txt"), content).unwrap();
        let result = read_file(
            tmp.path(),
            &serde_json::json!({"path":"unicode.txt", "start_line":1, "end_line":600}),
        );
        assert!(!result.is_error, "{}", result.output);
        assert!(
            result.output.chars().count()
                > astra_core::runtime_limits::DEFAULT_READ_FILE_RESULT_CHARS
        );
        assert!(
            result.output.chars().count() <= astra_core::runtime_limits::MAX_READ_FILE_RESULT_CHARS
        );
        assert!(result.output.contains("Requested through 600 of 600"));
        let last: usize = result
            .output
            .split("delivered through line ")
            .nth(1)
            .and_then(|suffix| suffix.split('.').next())
            .unwrap()
            .parse()
            .unwrap();
        assert!(result.output.contains(&format!("line-{last} ")));
        assert!(!result.output.contains(&format!("line-{} ", last + 1)));
        let next = read_file(
            tmp.path(),
            &serde_json::json!({"path":"unicode.txt", "start_line":last + 1, "end_line":last + 2}),
        );
        assert!(next.output.contains(&format!("line-{} ", last + 1)));
    }

    #[test]
    fn full_read_preserves_source_lines_after_multiline_redaction() {
        let tmp = TempDir::new().unwrap();
        let mut source =
            String::from("-----BEGIN PRIVATE KEY-----\nprivatebody\n-----END PRIVATE KEY-----\n");
        for line in 4..=220 {
            source.push_str(&format!("source-{line:04} {}\n", "x".repeat(90)));
        }
        std::fs::write(tmp.path().join("redacted.txt"), source).unwrap();
        let result = read_file(tmp.path(), &serde_json::json!({"path":"redacted.txt"}));
        assert!(!result.is_error);
        assert!(!result.output.contains("privatebody"));
        let last: usize = result
            .output
            .split("delivered through line ")
            .nth(1)
            .unwrap()
            .split('.')
            .next()
            .unwrap()
            .parse()
            .unwrap();
        assert!(
            result.output.lines().any(|line| line
                .trim_start()
                .starts_with(&format!("{last}\tsource-{last:04}"))),
            "{}",
            result.output
        );
        let next = read_file(
            tmp.path(),
            &serde_json::json!({
                "path":"redacted.txt", "start_line":last + 1, "end_line":last + 1
            }),
        );
        assert!(next.output.contains(&format!("source-{:04}", last + 1)));
    }

    #[test]
    fn first_line_must_leave_room_for_the_next_line_hint() {
        for (first, max_bytes) in [("a".repeat(7300), 32000), ("界".repeat(2434), 8000)] {
            let source = format!("{first}\n{}", "b".repeat(512));
            let page = bounded_numbered_source(&source, 1, 2, 2, 8000, max_bytes);
            assert_eq!(page.complete_lines, 1);
            assert!(page.output.starts_with(&format!("1\t{first}\n")));
            assert!(page.output.contains("start_line=2"));
            assert!(!page.output.contains("middle omitted"));
        }
        for size in [7486, 27000] {
            let source = format!("HEAD{}TAIL\nnext", "x".repeat(size - 8));
            let page = bounded_numbered_source(&source, 1, 2, 2, 8000, 32000);
            assert_eq!(page.complete_lines, 0);
            assert!(page.output.starts_with("1\tHEAD") && page.output.ends_with("TAIL"));
            assert!(page.output.contains("start_line=2"));
            assert_eq!(page.output.matches("middle omitted").count(), 1);
            assert!(page.output.chars().count() <= 7488);
        }
    }

    #[test]
    fn small_numbered_source_budget_keeps_continuation() {
        let content = (1..=100)
            .map(|line| format!("line-{line:03} {}", "x".repeat(25)))
            .collect::<Vec<_>>()
            .join("\n");
        let output = bounded_numbered_source(&content, 1, 100, 100, 1_024, 1_024).output;
        assert!(output.len() <= 1_024);
        assert!(output.contains("Continue with start_line="), "{output}");
    }

    #[test]
    fn partial_line_preserves_marker_boundaries_with_both_limits() {
        let marker = "[REDACTED:PRIVATE_KEY]";
        let text = format!(
            "HEAD{}{}{}{}{}TAIL",
            "界".repeat(40),
            marker,
            "a".repeat(2000),
            marker,
            "界".repeat(40)
        );
        for limit in 240..460 {
            let delivery = bounded_numbered_source(&text, 9, 9, 9, 640, limit);
            assert_eq!(delivery.complete_lines, 0);
            assert!(delivery.output.len() <= limit && delivery.output.chars().count() <= 640);
            assert!(delivery.output.starts_with("9\tHEAD") && delivery.output.ends_with("TAIL"));
            let plain = delivery.output.replace(marker, "");
            assert!(
                !plain.contains("REDAC") && !plain.contains("KEY]"),
                "{plain}"
            );
        }
    }

    #[test]
    fn read_file_outline_returns_signatures() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(
            tmp.path().join("lib.rs"),
            "pub struct User;\n\npub fn parse() {}\nfn helper() {}\n",
        )
        .unwrap();

        let result = read_file(
            tmp.path(),
            &serde_json::json!({"path": "lib.rs", "outline": true}),
        );

        assert!(!result.is_error);
        assert!(
            result.output.contains("# Outline"),
            "got: {}",
            result.output
        );
        assert!(result.output.contains("parse"), "got: {}", result.output);
        assert!(result.output.contains("User"), "got: {}", result.output);
    }

    #[test]
    fn read_file_outline_pages_preserve_every_declaration_and_source_bound() {
        let tmp = TempDir::new().unwrap();
        let source: String = (1..=400)
            .map(|n| format!("fn head_{n}_α() {{}} fn tail_{n}() {{}}\n"))
            .collect();
        // A smaller requested range can hit either budget independently.
        let range = ReadLineRange {
            start_line: 21,
            end_line: 99,
        };
        for (chars, bytes) in [(320, 500), (500, 320)] {
            let page = read_file_outline(
                Path::new("large.rs"),
                &source,
                400,
                Some(&range),
                chars,
                bytes,
            );
            assert!(page.chars().count() <= chars && page.len() <= bytes);
            assert!(page.contains("L21: fn head_21_α()"));
            assert!(page.ends_with(", end_line=99]"));
        }

        std::fs::write(tmp.path().join("large.rs"), source).unwrap();
        let mut args = serde_json::json!({"path": "large.rs", "outline": true});
        let mut expected = 1;
        loop {
            let result = read_file(tmp.path(), &args);
            assert!(!result.is_error);
            let mut rows = result.output.lines().skip(1).peekable();
            while rows
                .peek()
                .is_some_and(|row| !row.starts_with("[truncated"))
            {
                let n = expected;
                assert_eq!(rows.next().unwrap(), format!("L{n}: fn head_{n}_α()"));
                assert_eq!(rows.next().unwrap(), format!("L{n}: fn tail_{n}()"));
                expected += 1;
            }
            let Some(cursor) = rows.next() else { break };
            assert!(expected > args["start_line"].as_u64().unwrap_or(1));
            assert_eq!(
                cursor,
                format!(
                    "[truncated — continue with outline=true, start_line={expected}, end_line=400]"
                )
            );
            args["start_line"] = expected.into();
            args["end_line"] = 400.into();
        }
        assert!(args["start_line"].is_number());
        assert_eq!(expected, 401);
    }

    #[test]
    fn read_file_outline_does_not_loop_on_an_oversized_declaration_group() {
        let source = "fn x() {} ".repeat(90) + "\nfn last() {}";
        let result = read_file_outline(Path::new("large.rs"), &source, 2, None, 300, 300);
        assert!(result.contains("Read line 1 without outline"));
        assert!(result.contains("start_line=2, end_line=2"));
        assert!(result.len() <= 300);
    }

    #[test]
    fn read_file_outline_selects_declaration_starts_in_original_source() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(
            tmp.path().join("lib.rs"),
            "struct A;\nimpl A {\n    fn first() {\n    }\n    fn second() {}\n}\nfn last() {}\n",
        )
        .unwrap();
        let outline = |start, end| {
            read_file(
                tmp.path(),
                &serde_json::json!({
                    "path": "lib.rs", "outline": true, "start_line": start, "end_line": end,
                }),
            )
        };
        let page = outline(5, 3);
        assert!(!page.is_error);
        assert!(
            page.output.contains("L3:") && page.output.contains("first"),
            "{}",
            page.output
        );
        assert!(page.output.contains("L5:") && page.output.contains("second"));
        assert!(!page.output.contains("L1:") && !page.output.contains("last"));
        let empty = outline(4, 4);
        assert!(
            !empty.is_error
                && empty
                    .output
                    .contains("no definitions found starting in lines 4-4")
        );
        assert!(outline(8, 10).is_error);
    }

    #[test]
    fn read_file_outline_uses_language_grammar_and_source_coordinates() {
        let tmp = TempDir::new().unwrap();
        for (name, source, signature) in [
            (
                "lib.rs",
                "// fn invented() {}\n\npub fn actual() {}\n",
                "pub fn actual",
            ),
            (
                "types.pyi",
                "# def invented(): pass\n\ndef actual(key=\"AKIAIOSFODNN7EXAMPLE\"): ...\n",
                "def actual",
            ),
            (
                "module.mjs",
                "// function invented() {}\n\nexport function actual() {}\n",
                "function actual",
            ),
            (
                "module.mts",
                "// function invented() {}\n\nexport function actual(): void {}\n",
                "function actual",
            ),
        ] {
            std::fs::write(tmp.path().join(name), source).unwrap();
            let result = read_file(
                tmp.path(),
                &serde_json::json!({"path": name, "outline": true}),
            );
            assert!(!result.is_error, "{}", result.output);
            assert!(result.output.contains(signature), "{}", result.output);
            assert!(result.output.contains("3:"), "{}", result.output);
            assert!(!result.output.contains("invented"), "{}", result.output);
            assert!(
                !result.output.contains("AKIAIOSFODNN7EXAMPLE"),
                "{}",
                result.output
            );
            if name == "types.pyi" {
                assert!(
                    result.output.contains("[REDACTED:AWS_ACCESS_KEY]"),
                    "{}",
                    result.output
                );
            }
        }
    }

    #[test]
    fn read_file_outline_without_definitions_reports_no_definitions() {
        let tmp = TempDir::new().unwrap();
        for (name, source) in [
            ("notes.txt", "fn invented() {}\nclass Imaginary {}\n"),
            ("lib.rs", "// fn invented() {}\n/* struct Imaginary; */\n"),
            ("source.kt", "class Imaginary {}\n"),
            ("source.scala", "class Imaginary {}\n"),
            ("source.cs", "class Imaginary {}\n"),
        ] {
            std::fs::write(tmp.path().join(name), source).unwrap();
            let result = read_file(
                tmp.path(),
                &serde_json::json!({"path": name, "outline": true}),
            );
            assert!(!result.is_error);
            assert!(
                result.output.contains("no definitions found"),
                "{}",
                result.output
            );
            assert!(!result.output.contains("Imaginary"));
            assert!(!result.output.contains("invented"));
        }
    }

    #[test]
    fn read_file_auto_paginates_large_files() {
        let tmp = TempDir::new().unwrap();
        // Create file larger than READ_FILE_SIZE_LIMIT (80KB) with 3000 lines
        let mut large = String::new();
        for i in 1..=3000 {
            large.push_str(&format!(
                "Line {}: Some content here to make the file larger\n",
                i
            ));
        }
        std::fs::write(tmp.path().join("big.txt"), &large).unwrap();

        let result = read_file(tmp.path(), &serde_json::json!({"path": "big.txt"}));

        // Should NOT be an error anymore - returns preview instead
        assert!(!result.is_error, "got error: {}", result.output);
        // Should contain preview header
        assert!(
            result.output.contains("Large file preview"),
            "got: {}",
            result.output
        );
        // Should have first lines section
        assert!(
            result.output.contains("First lines"),
            "got: {}",
            result.output
        );
        // Should have line 1 content
        assert!(result.output.contains("Line 1:"), "got: {}", result.output);
        // Should mention omitted lines
        assert!(
            result.output.contains("lines omitted"),
            "got: {}",
            result.output
        );
        // Should have last lines section
        assert!(
            result.output.contains("Last lines"),
            "got: {}",
            result.output
        );
        assert!(
            result.output.contains("start_line"),
            "got: {}",
            result.output
        );
    }

    #[test]
    fn bounded_file_read_enforces_limit_when_metadata_understates_size() {
        let tmp = TempDir::new().unwrap();
        let path = tmp.path().join("growing.txt");
        std::fs::write(&path, b"1234").unwrap();
        assert_eq!(
            read_bounded_tool_file(&path, 1, 4, "read_file").unwrap(),
            b"1234"
        );
        std::fs::write(&path, b"12345").unwrap();
        let error = read_bounded_tool_file(&path, 1, 4, "read_file").unwrap_err();
        assert!(error.output.contains("too large"));
        // The read crossed its byte limit after opening the file.
        assert!(error.metadata.unwrap().get("execution_started").is_none());
    }

    #[test]
    fn read_file_rejects_extremely_large_files() {
        let tmp = TempDir::new().unwrap();
        let big_path = tmp.path().join("huge.txt");
        // Create a file just over the 10MB hard limit using sparse write.
        let f = std::fs::File::create(&big_path).unwrap();
        f.set_len((10 * 1024 * 1024 + 1) as u64).unwrap();

        for args in [
            serde_json::json!({"path": "huge.txt"}),
            serde_json::json!({"path": "huge.txt", "start_line": 1, "end_line": 1}),
            serde_json::json!({"path": "huge.txt", "outline": true}),
        ] {
            let result = read_file(tmp.path(), &args);
            assert!(result.is_error, "expected error, got: {}", result.output);
            assert!(
                result.output.contains("too large"),
                "got: {}",
                result.output
            );
            let evidence = result
                .metadata
                .as_ref()
                .and_then(|metadata| metadata.get("recovery_evidence"))
                .cloned()
                .and_then(|value| {
                    serde_json::from_value::<astra_core::ToolFailureEvidence>(value).ok()
                })
                .expect("large-file rejection must preserve structured recovery evidence");
            assert_eq!(evidence.cause, astra_core::ToolFailureCause::InputTooLarge);
            assert_eq!(
                evidence.recovery_actions,
                vec![astra_core::ToolRecoveryAction::SearchBeforeRead]
            );
        }
    }

    #[test]
    fn read_file_rejects_binary_extensions() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("data.db"), b"\0\0\0sqlite").unwrap();

        let result = read_file(tmp.path(), &serde_json::json!({"path": "data.db"}));

        assert!(result.is_error);
        assert!(
            result.output.contains("binary file"),
            "got: {}",
            result.output
        );
    }

    #[test]
    fn read_file_returns_image_data_uri() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(
            tmp.path().join("tiny.png"),
            [0x89, b'P', b'N', b'G', b'\r', b'\n', 0x1A, b'\n'],
        )
        .unwrap();

        let result = read_file(tmp.path(), &serde_json::json!({"path": "tiny.png"}));

        assert!(!result.is_error);
        assert!(
            result.output.starts_with("data:image/png;base64,"),
            "got: {}",
            result.output
        );
    }

    // --- Bug #9: large image base64 must be capped by output limit ---
    #[test]
    fn read_file_image_base64_is_capped() {
        let tmp = TempDir::new().unwrap();
        // Create a ~1MB fake PNG (just PNG header + random data)
        let mut data = vec![0x89, b'P', b'N', b'G', b'\r', b'\n', 0x1A, b'\n'];
        data.extend(vec![0xAB; 1_000_000]); // ~1MB body
        std::fs::write(tmp.path().join("big.png"), &data).unwrap();

        let result = read_file(tmp.path(), &serde_json::json!({"path": "big.png"}));

        assert!(!result.is_error);
        assert!(result.output.starts_with("data:image/png;base64,"));
        // The output must be capped — raw base64 of 1MB is ~1.33MB chars.
        // per_tool_output_limit() caps it (typically 80-200KB).
        let limit = per_tool_output_limit("read_file");
        assert!(
            result.output.len() <= limit + 200, // small tolerance for prefix
            "Image base64 output {} should be capped at ~{limit}",
            result.output.len()
        );
    }

    // Supplementary: truncated image output contains truncation marker
    #[test]
    fn read_file_image_truncated_has_marker() {
        let tmp = TempDir::new().unwrap();
        let mut data = vec![0x89, b'P', b'N', b'G', b'\r', b'\n', 0x1A, b'\n'];
        data.extend(vec![0xAB; 1_000_000]);
        std::fs::write(tmp.path().join("big.png"), &data).unwrap();

        let result = read_file(tmp.path(), &serde_json::json!({"path": "big.png"}));

        assert!(!result.is_error);
        let limit = per_tool_output_limit("read_file");
        // If the image is larger than limit, it must contain a truncation indicator
        if result.output.len() < 1_300_000 {
            // Was truncated — verify marker or that it's shorter than raw base64
            assert!(
                result.output.contains("truncated")
                    || result.output.contains("…")
                    || result.output.len() <= limit + 200,
                "Truncated image should have marker or be within limit, len={}",
                result.output.len()
            );
        }
    }

    #[test]
    fn read_file_inclusive_range_reads_correct_lines() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("test.txt"), "a\nb\nc\nd").unwrap();

        // start_line=2, end_line=3 → lines 2-3
        let result = read_file(
            tmp.path(),
            &serde_json::json!({"path": "test.txt", "start_line": 2, "end_line": 3}),
        );

        assert!(
            !result.is_error,
            "expected success, got error: {}",
            result.output
        );
        assert!(
            result.output.contains("b") && result.output.contains("c"),
            "expected lines 2-3, got: {}",
            result.output
        );
    }

    #[test]
    fn read_file_large_inclusive_range() {
        let tmp = TempDir::new().unwrap();
        let mut content = String::new();
        for line in 1..=3_200 {
            content.push_str(&format!("line {line}\n"));
        }
        std::fs::write(tmp.path().join("tool-result.txt"), content).unwrap();

        let result = read_file(
            tmp.path(),
            &serde_json::json!({"path": "tool-result.txt", "start_line": 300, "end_line": 799}),
        );

        assert!(
            !result.is_error,
            "expected success, got error: {}",
            result.output
        );
        assert!(
            result.output.contains("line 300"),
            "expected first requested line, got: {}",
            result.output
        );
        assert!(
            result.output.contains("line 799"),
            "expected final requested line, got: {}",
            result.output
        );
    }

    #[test]
    fn read_file_start_line_beyond_file_gives_error() {
        let tmp = TempDir::new().unwrap();
        let json = serde_json::json!({
            "status": "completed",
            "results": [
                {"slot_index": 0, "result": {"summary": "first review"}},
                {"slot_index": 1, "result": {"summary": "second review"}}
            ]
        })
        .to_string();
        std::fs::write(tmp.path().join("fanout-result.txt"), json).unwrap();

        let result = read_file(
            tmp.path(),
            &serde_json::json!({
                "path": "fanout-result.txt",
                "start_line": 300,
                "end_line": 309
            }),
        );

        // line 300 on a single-line file exceeds the file length.
        assert!(result.is_error, "got: {}", result.output);
        assert!(
            result.output.contains("exceeds"),
            "expected range-exceeds-file error, got: {}",
            result.output
        );
    }

    #[test]
    fn read_file_reorders_reversed_range() {
        let dir = TempDir::new().unwrap();
        std::fs::write(dir.path().join("lines.txt"), "a\nb\nc\nd\ne\n").unwrap();
        let read = |start, end| {
            read_file(
                dir.path(),
                &serde_json::json!({
                    "path": "lines.txt", "start_line": start, "end_line": end
                }),
            )
        };
        let reversed = read(4, 2);
        let ordered = read(2, 4);
        assert!(!reversed.is_error, "{:?}", reversed);
        assert_eq!(reversed.output, ordered.output);
        assert!(reversed.output.contains("2\tb"));
        assert!(read(0, 2).is_error);
        assert!(read(9, 7).is_error);
        std::fs::write(dir.path().join("empty.txt"), "").unwrap();
        let empty = read_file(
            dir.path(),
            &serde_json::json!({"path":"empty.txt", "start_line":4, "end_line":2}),
        );
        assert!(
            empty.is_error && empty.output.contains("start_line 2"),
            "{empty:?}"
        );
    }

    #[test]
    fn read_file_argument_failures_preserve_recovery_evidence() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("test.txt"),
            "Error: ordinary file content\n",
        )
        .unwrap();
        for args in [
            serde_json::json!(null),
            serde_json::json!({}),
            serde_json::json!({"path": ""}),
            serde_json::json!({"path": "missing.txt", "unknown": true}),
            serde_json::json!({"path": "missing.txt", "start_line": 0}),
            serde_json::json!({"path": "missing.txt", "start_line": -1}),
            serde_json::json!({"path": "missing.txt", "start_line": 1.5}),
            serde_json::json!({"path": "missing.txt", "end_line": "2"}),
            serde_json::json!({"path": "missing.txt", "outline": 1}),
        ] {
            let result = read_file(dir.path(), &args);
            assert!(result.is_error, "{args}: {result:?}");
            let metadata = result.metadata.as_ref().unwrap();
            assert_eq!(metadata["execution_started"], false);
            assert_eq!(metadata["disposition"], "rejected");
            assert_eq!(metadata["execution_fact"], "not_executed");
            assert_eq!(
                metadata["error_kind"],
                astra_core::ErrorKind::ToolInvalidArgs.as_str()
            );
            let evidence: astra_core::ToolFailureEvidence =
                serde_json::from_value(metadata["recovery_evidence"].clone()).unwrap();
            assert_eq!(
                evidence.cause,
                astra_core::ToolFailureCause::InvalidArguments
            );
            assert_eq!(
                evidence.recovery_actions,
                vec![astra_core::ToolRecoveryAction::CorrectArguments]
            );
        }
        let read = |args: &Value| read_file(dir.path(), args);
        let corrected =
            read(&serde_json::json!({"path": "test.txt", "start_line": 1, "end_line": 1}));
        assert!(!corrected.is_error, "{corrected:?}");
        assert!(corrected.output.contains("Error: ordinary file content"));
        let missing = read(&serde_json::json!({"path": "missing.txt"}));
        assert!(missing.is_error);
        assert!(missing.metadata.as_ref().is_none_or(
            |metadata| metadata.get("disposition") != Some(&serde_json::json!("rejected"))
        ));
        assert!(
            missing
                .metadata
                .as_ref()
                .is_none_or(|metadata| metadata.get("error_kind")
                    != Some(&serde_json::json!(
                        astra_core::ErrorKind::ToolInvalidArgs.as_str()
                    )))
        );
    }

    #[test]
    fn read_file_rejects_invalid_optional_arg_types() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("test.txt"), "a\nb\nc\nd").unwrap();

        let result = read_file(
            tmp.path(),
            &serde_json::json!({"path": "test.txt", "start_line": "2"}),
        );
        assert!(result.is_error);
        assert!(
            result.output.contains("`start_line`") && result.output.contains("positive integer"),
            "got: {}",
            result.output
        );

        let result = read_file(
            tmp.path(),
            &serde_json::json!({"path": "test.txt", "outline": 1}),
        );
        assert!(result.is_error);
        assert!(
            result.output.contains("`outline`") && result.output.contains("boolean"),
            "got: {}",
            result.output
        );
    }

    #[test]
    fn read_file_zero_end_line_explains_how_to_read_to_end() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("test.txt"), "a\nb\nc\n").unwrap();

        let result = read_file(
            tmp.path(),
            &serde_json::json!({"path": "test.txt", "start_line": 2, "end_line": 0}),
        );

        assert!(result.is_error);
        assert!(result.output.contains("`end_line`"), "{}", result.output);
        assert!(
            result.output.contains("Omit `end_line`"),
            "{}",
            result.output
        );
    }

    #[test]
    fn write_and_read() {
        let tmp = TempDir::new().unwrap();
        let w_args = serde_json::json!({"path": "new.txt", "content": "hello world"});
        let w_result = write_file(tmp.path(), &w_args);
        assert!(!w_result.is_error);

        let r_args = serde_json::json!({"path": "new.txt"});
        let r_result = read_file(tmp.path(), &r_args);
        assert!(r_result.output.contains("hello world"));
    }

    #[test]
    fn write_file_text_extensions_get_trailing_newline() {
        let tmp = TempDir::new().unwrap();
        let args = serde_json::json!({"path": "permissions.json", "content": "{\"allow\":[]}"});

        let result = write_file(tmp.path(), &args);

        assert!(!result.is_error, "got error: {}", result.output);
        let content = std::fs::read_to_string(tmp.path().join("permissions.json")).unwrap();
        assert_eq!(content, "{\"allow\":[]}\n");
    }

    #[test]
    fn write_file_binary_extensions_do_not_get_trailing_newline() {
        let tmp = TempDir::new().unwrap();
        let args = serde_json::json!({"path": "payload.bin", "content": "abc"});

        let result = write_file(tmp.path(), &args);

        assert!(!result.is_error, "got error: {}", result.output);
        let content = std::fs::read(tmp.path().join("payload.bin")).unwrap();
        assert_eq!(content, b"abc");
    }

    #[test]
    fn write_file_commits_prepared_bytes_without_implicit_formatting() {
        let tmp = TempDir::new().unwrap();
        let args =
            serde_json::json!({"path": "main.rs", "content": "fn main(){println!(\"hi\");}"});

        let result = write_file(tmp.path(), &args);

        assert!(!result.is_error, "got error: {}", result.output);
        let content = std::fs::read_to_string(tmp.path().join("main.rs")).unwrap();
        assert_eq!(content, "fn main(){println!(\"hi\");}\n");
    }

    #[test]
    fn write_file_success_proves_commit_not_syntax_validation() {
        let tmp = TempDir::new().unwrap();
        let target = tmp.path().join("main.rs");
        std::fs::write(&target, "fn main() {}\n").unwrap();
        let args = serde_json::json!({
            "path": "main.rs",
            "content": "fn main(){ println!(\"hi); }"
        });

        let result = write_file(tmp.path(), &args);

        assert!(!result.is_error, "commit failed: {}", result.output);
        let content = std::fs::read_to_string(target).unwrap();
        assert_eq!(content, "fn main(){ println!(\"hi); }\n");
    }

    #[test]
    fn empty_replacement_and_file_content_survive_invocation_validation() {
        use crate::schemas::validate_tool_arguments;

        let root = TempDir::new().unwrap();
        let path = root.path().join("sample.txt");
        for (args, expected) in [
            (
                serde_json::json!({"path":"sample.txt","old_str":"DELETE","new_str":""}),
                "kept\n",
            ),
            (
                serde_json::json!({"edits":[{"path":"sample.txt","old_str":"DELETE","new_str":""}]}),
                "kept\n",
            ),
            (
                serde_json::json!({"path":"sample.txt","edits":[{"old_str":"DELETE","new_str":" "}]}),
                " kept\n",
            ),
        ] {
            std::fs::write(&path, "DELETEkept\n").unwrap();
            validate_tool_arguments("str_replace", &args).unwrap();
            let result = str_replace(root.path(), &args);
            assert!(!result.is_error, "{}", result.output);
            assert_eq!(std::fs::read_to_string(&path).unwrap(), expected);
        }

        for edit in [
            serde_json::json!({"old_str":"kept"}),
            serde_json::json!({"old_str":"kept","new_str":null}),
            serde_json::json!({"old_str":" ","new_str":""}),
        ] {
            let args = serde_json::json!({"path":"sample.txt","edits":[edit]});
            let rejected = validate_tool_arguments("str_replace", &args).unwrap_err();
            assert_eq!(rejected.rejection_output()["executed"], false);
            if args["edits"][0].get("new_str").is_none() {
                assert!(
                    rejected
                        .output()
                        .contains("missing required field `new_str`")
                );
            }
        }
        let args = serde_json::json!({"path":"sample.txt", "content":""});
        validate_tool_arguments("write_file", &args).unwrap();
        let result = write_file(root.path(), &args);
        assert!(!result.is_error, "{}", result.output);
        assert!(std::fs::read(&path).unwrap().is_empty());
    }

    #[test]
    fn str_replace_preserves_unrelated_formatting_in_single_and_batch_edits() {
        let root = TempDir::new().unwrap();
        let source = "fn   keep( ){let   value=1;}\nfn change(){let n=2;}\n";
        for args in [
            serde_json::json!({"path":"main.rs", "old_str":"let n=2;", "new_str":"let n=3;"}),
            serde_json::json!({"path":"main.rs", "edits":[{"old_str":"let n=2;", "new_str":"let n=3;"}]}),
        ] {
            std::fs::write(root.path().join("main.rs"), source).unwrap();
            let result = str_replace(root.path(), &args);
            assert!(!result.is_error, "{}", result.output);
            assert_eq!(
                std::fs::read_to_string(root.path().join("main.rs")).unwrap(),
                "fn   keep( ){let   value=1;}\nfn change(){let n=3;}\n"
            );
        }
    }

    #[test]
    fn prepare_write_file_missing_path_guides_retry_same_tool() {
        let tmp = TempDir::new().unwrap();
        let err = prepare_write_file(tmp.path(), &serde_json::json!({"content": "hello"}))
            .expect_err("missing path should fail");
        assert!(err.is_error);
        assert!(err.output.contains("Missing 'path' parameter"));
        assert!(err.output.contains("Retry write_file"));
        assert!(err.output.contains("path and content"));
        assert!(
            !err.output.contains("delete=true"),
            "path-missing error must not suggest delete=true (write-only path)"
        );
        assert!(err.output.contains("Do not switch to bash"));
    }

    #[test]
    fn prepare_write_file_missing_content_guides_retry_same_tool() {
        let tmp = TempDir::new().unwrap();
        let err = prepare_write_file(tmp.path(), &serde_json::json!({"path": "note.txt"}))
            .expect_err("missing content should fail");
        assert!(err.is_error);
        assert!(err.output.contains("Missing 'content' parameter"));
        assert!(err.output.contains("Retry write_file"));
        assert!(err.output.contains("path and content"));
        // The delete=true hint is intentionally absent: if delete=true is present,
        // the executor routes to delete_file before prepare_write_file is called,
        // so this error only fires when delete is definitely NOT true.
        assert!(
            !err.output.contains("set delete=true"),
            "content-missing error must not suggest delete=true (unreachable path)"
        );
        assert!(err.output.contains("Do not switch to bash"));
    }

    #[test]
    fn prepare_write_file_rejects_unknown_fields() {
        let tmp = TempDir::new().unwrap();
        let err = prepare_write_file(
            tmp.path(),
            &serde_json::json!({
                "path": "note.txt",
                "content": "hello",
                "mode": "append"
            }),
        )
        .expect_err("unknown fields should fail");

        assert!(err.is_error);
        assert!(err.output.contains("unknown field 'mode'"));
        assert!(err.output.contains("write_file"));
        assert!(
            !tmp.path().join("note.txt").exists(),
            "unknown fields must fail before writing"
        );
    }

    #[test]
    fn write_file_rejects_missing_parent_instead_of_creating_stale_path_tree() {
        let tmp = TempDir::new().unwrap();
        std::fs::create_dir_all(tmp.path().join("crates/runtime/src/server")).unwrap();
        std::fs::write(
            tmp.path().join("crates/runtime/src/server/header_utils.rs"),
            "current",
        )
        .unwrap();

        let result = write_file(
            tmp.path(),
            &serde_json::json!({
                "path": "old/workspace/src/server/header_utils.rs",
                "content": "stale"
            }),
        );

        assert!(result.is_error);
        assert!(
            result.output.contains("PATH_RESOLUTION_FAILED"),
            "{}",
            result.output
        );
        assert!(
            result
                .output
                .contains("crates/runtime/src/server/header_utils.rs"),
            "{}",
            result.output
        );
        assert!(
            !tmp.path().join("old").exists(),
            "write_file must not create a missing parent tree for stale paths"
        );
    }

    #[test]
    fn str_replace_missing_path_reports_own_tool_name() {
        let tmp = TempDir::new().unwrap();
        let result = str_replace(
            tmp.path(),
            &serde_json::json!({
                "path": "missing/file.txt",
                "old_str": "alpha",
                "new_str": "beta"
            }),
        );

        assert!(result.is_error);
        assert!(
            result
                .output
                .contains("PATH_RESOLUTION_FAILED: str_replace target"),
            "{}",
            result.output
        );
    }

    #[test]
    fn multi_edit_missing_path_reports_own_tool_name() {
        let tmp = TempDir::new().unwrap();
        let result = multi_edit(
            tmp.path(),
            &serde_json::json!({
                "path": "missing/file.txt",
                "edits": [
                    {"old_str": "alpha", "new_str": "beta"}
                ]
            }),
        );

        assert!(result.is_error);
        assert!(
            result
                .output
                .contains("PATH_RESOLUTION_FAILED: multi_edit target"),
            "{}",
            result.output
        );
    }

    #[test]
    fn str_replace_basic() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("f.txt"), "foo bar baz").unwrap();
        let args = serde_json::json!({"path": "f.txt", "old_str": "bar", "new_str": "qux"});
        let result = str_replace(tmp.path(), &args);
        assert!(!result.is_error);
        let content = std::fs::read_to_string(tmp.path().join("f.txt")).unwrap();
        assert_eq!(content, "foo qux baz\n");
    }

    #[test]
    fn str_replace_rejects_overlapping_literal_occurrences() {
        for (raw, anchor) in [("aaa", "aa"), ("界界界", "界界")] {
            let tmp = TempDir::new().unwrap();
            let path = tmp.path().join("f.data");
            std::fs::write(&path, raw).unwrap();
            let result = str_replace(
                tmp.path(),
                &serde_json::json!({"path":"f.data","old_str":anchor,"new_str":"z"}),
            );
            assert!(
                result.is_error,
                "overlapping exact anchors must be ambiguous"
            );
            assert_eq!(std::fs::read_to_string(&path).unwrap(), raw);
            let all = str_replace(
                tmp.path(),
                &serde_json::json!({"path":"f.data","old_str":anchor,"new_str":"z","replace_all":true}),
            );
            assert!(!all.is_error, "{}", all.output);
            assert!(std::fs::read_to_string(path).unwrap().starts_with('z'));
        }
    }

    #[test]
    fn str_replace_rejects_overlapping_quote_normalized_occurrences() {
        let tmp = TempDir::new().unwrap();
        let path = tmp.path().join("f.data");
        for raw in ["“““", "“””"] {
            std::fs::write(&path, raw).unwrap();
            let result = str_replace(
                tmp.path(),
                &serde_json::json!({"path":"f.data","old_str":"\"\"","new_str":"x"}),
            );
            assert!(
                result.is_error,
                "overlapping normalized matches must be ambiguous"
            );
            assert_eq!(std::fs::read_to_string(&path).unwrap(), raw);
        }
        let all = str_replace(
            tmp.path(),
            &serde_json::json!({"path":"f.data","old_str":"\"\"","new_str":"x","replace_all":true}),
        );
        assert!(!all.is_error, "{}", all.output);
        assert_eq!(std::fs::read_to_string(path).unwrap(), "x”");
    }

    #[test]
    fn str_replace_handles_unicode_and_empty_fuzzy_anchors() {
        let tmp = TempDir::new().unwrap();
        let path = tmp.path().join("f.data");
        std::fs::write(&path, "你好").unwrap();
        let result = str_replace(
            tmp.path(),
            &serde_json::json!({"path":"f.data","old_str":"1. 你","new_str":"再"}),
        );
        assert!(!result.is_error, "{}", result.output);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "再好");
        let result = str_replace(
            tmp.path(),
            &serde_json::json!({"path":"f.data","old_str":"1.","new_str":"x"}),
        );
        assert!(result.is_error, "an empty stripped anchor must be rejected");
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "再好");
        std::fs::write(&path, "你\n好吗").unwrap();
        let escaped = str_replace(
            tmp.path(),
            &serde_json::json!({"path":"f.data","old_str":"你\\n好","new_str":"再"}),
        );
        assert!(!escaped.is_error, "{}", escaped.output);
        assert_eq!(std::fs::read_to_string(path).unwrap(), "再吗");
    }

    #[test]
    fn str_replace_checks_overlapping_pem_anchor_locations() {
        for duplicate in [false, true] {
            let tmp = TempDir::new().unwrap();
            let blocks = (0..3)
                .map(|i| {
                    format!(
                        "-----BEGIN PRIVATE KEY-----\nkey{}\n-----END PRIVATE KEY-----",
                        if duplicate { 0 } else { i }
                    )
                })
                .collect::<Vec<_>>();
            let raw = blocks.join("\n");
            let path = tmp.path().join("keys.data");
            std::fs::write(&path, &raw).unwrap();
            let safe = astra_text_utils::credential_redaction::redact_credentials_in_text(&raw).0;
            let markers = safe.lines().collect::<Vec<_>>();
            let anchor = markers[1..].join("\n");
            let result = str_replace(
                tmp.path(),
                &serde_json::json!({"path":"keys.data","old_str":anchor,"new_str":"replaced"}),
            );
            let actual = std::fs::read_to_string(path).unwrap();
            if duplicate {
                assert!(result.is_error, "ambiguous anchor must not write");
                assert_eq!(actual, raw);
            } else {
                assert!(!result.is_error, "{}", result.output);
                assert_eq!(actual, format!("{}\nreplaced", blocks[0]));
            }
        }
    }

    #[test]
    fn str_replace_rejects_noncanonical_overlapping_pem_occurrence() {
        let tmp = TempDir::new().unwrap();
        let first = "-----BEGIN PRIVATE KEY-----\nfirst\n-----END PRIVATE KEY-----";
        let second = "-----BEGIN PRIVATE KEY-----\nsecond\n-----END PRIVATE KEY-----";
        let raw = format!("{first}{}{second}-", &second[5..]);
        let path = tmp.path().join("keys.data");
        std::fs::write(&path, &raw).unwrap();
        let safe = astra_text_utils::credential_redaction::redact_credentials_in_text(&raw).0;
        let anchor = &safe[safe.rfind("[REDACTED:").unwrap()..];
        let result = str_replace(
            tmp.path(),
            &serde_json::json!({"path":"keys.data","old_str":anchor,"new_str":"replaced"}),
        );
        assert!(
            result.is_error,
            "a raw overlapping duplicate must not be written"
        );
        assert_eq!(std::fs::read_to_string(path).unwrap(), raw);
    }

    #[test]
    fn str_replace_accepts_reference_from_overlapping_redaction_rules() {
        let tmp = TempDir::new().unwrap();
        let path = tmp.path().join("config.data");
        let raw =
            "--token abcdefghijklmnopqrstAKIAABCDEFGHIJKLMNOP\n--token abcdefghijklmnopqrst\n";
        std::fs::write(&path, raw).unwrap();
        let safe = astra_text_utils::credential_redaction::redact_credentials_in_text(raw).0;
        let result = str_replace(
            tmp.path(),
            &serde_json::json!({"path":"config.data","old_str":safe,"new_str":"replaced"}),
        );
        assert!(!result.is_error, "{}", result.output);
        assert_eq!(std::fs::read_to_string(path).unwrap(), "replaced");
    }

    #[test]
    fn source_read_and_edit_share_overlapping_credential_groups() {
        let tmp = TempDir::new().unwrap();
        let path = tmp.path().join("config.data");
        let raw = "--token AKIAABCDEFGHIJKLMNOPsuffixsuffixsuffix";
        std::fs::write(&path, raw).unwrap();
        let read = read_file(
            tmp.path(),
            &serde_json::json!({"path":"config.data","start_line":1,"end_line":1}),
        );
        assert!(
            !read.is_error && !read.output.contains("suffixsuffixsuffix"),
            "{}",
            read.output
        );
        let start = read.output.find("[REDACTED:").unwrap();
        let end = start + read.output[start..].find(']').unwrap() + 1;
        let result = str_replace(
            tmp.path(),
            &serde_json::json!({"path":"config.data","old_str":&read.output[start..end],"new_str":"replaced"}),
        );
        assert!(!result.is_error, "{}", result.output);
        assert_eq!(std::fs::read_to_string(path).unwrap(), "--token replaced");
    }

    #[test]
    fn str_replace_rejects_noop_after_line_ending_normalization() {
        let tmp = TempDir::new().unwrap();
        let path = tmp.path().join("f.txt");
        std::fs::write(&path, "a\n").unwrap();
        let before = std::fs::metadata(&path).unwrap();
        let result = str_replace(
            tmp.path(),
            &serde_json::json!({
                "path": "f.txt",
                "old_str": "a\n",
                "new_str": "a\r\n"
            }),
        );
        assert!(result.is_error, "normalized no-op must not report success");
        assert!(
            result.output.contains("normalized replacement"),
            "{}",
            result.output
        );
        assert_eq!(std::fs::read(&path).unwrap(), b"a\n");
        assert_eq!(std::fs::metadata(&path).unwrap().len(), before.len());
    }

    #[test]
    fn multi_edit_rejects_edits_that_cancel_after_normalization() {
        let tmp = TempDir::new().unwrap();
        let path = tmp.path().join("f.txt");
        std::fs::write(&path, "a\n").unwrap();
        let result = str_replace(
            tmp.path(),
            &serde_json::json!({
                "path": "f.txt",
                "edits": [
                    {"old_str": "a\n", "new_str": "a\r\n"},
                    {"old_str": "a\r\n", "new_str": "a\n"}
                ]
            }),
        );
        assert!(result.is_error, "cancelled normalized batch must fail");
        assert!(
            result.output.contains("normalized batch"),
            "{}",
            result.output
        );
        assert_eq!(std::fs::read(&path).unwrap(), b"a\n");
    }

    #[test]
    fn str_replace_resolves_non_secret_credential_reference() {
        let tmp = TempDir::new().unwrap();
        let raw = "AWS_ACCESS_KEY_ID=AKIAIOSFODNN7EXAMPLE\n";
        let path = tmp.path().join("config.conf");
        std::fs::write(&path, raw).unwrap();
        let (redacted, count) =
            astra_text_utils::credential_redaction::redact_credentials_in_text(raw);
        assert_eq!(count, 1);
        assert!(!redacted.contains("AKIAIOSFODNN7EXAMPLE"));

        let result = str_replace(
            tmp.path(),
            &serde_json::json!({
                "path": "config.conf",
                "old_str": "[REDACTED:AWS_ACCESS_KEY:invalid]",
                "new_str": "[configured-access-key]"
            }),
        );
        assert!(result.is_error, "a forged digest must fail closed");
        assert_eq!(std::fs::read_to_string(&path).unwrap(), raw);

        let marker = redacted
            .split_once('=')
            .and_then(|(_, value)| value.lines().next())
            .expect("marker should be present");
        let result = str_replace(
            tmp.path(),
            &serde_json::json!({
                "path": "config.conf",
                "old_str": marker,
                "new_str": "[configured-access-key]"
            }),
        );
        assert!(
            !result.is_error,
            "valid redaction reference: {}",
            result.output
        );
        let updated = std::fs::read_to_string(path).unwrap();
        assert!(updated.contains("[configured-access-key]"));
        assert!(!updated.contains("AKIAIOSFODNN7EXAMPLE"));
    }

    #[test]
    fn source_read_assignment_marker_edits_only_the_secret_value() {
        let secret = "synthetic-sensitive-value-0123456789";
        for (prefix, suffix) in [
            ("export AWS_SECRET_ACCESS_KEY='", "'\nnext=42\n"),
            ("AWS_SECRET_KEY=", "\nnext=42\n"),
            (
                "os.environ[\"AWS_SECRET_ACCESS_KEY\"] = \"",
                "\"\nnext=42\n",
            ),
            ("password = \"", "\";\nnext=42\n"),
            ("auth_token=", "\nnext=42\n"),
            ("config['api_key'] = '", "'\nnext=42\n"),
        ] {
            let root = TempDir::new().unwrap();
            let path = root.path().join("sample.conf");
            std::fs::write(&path, format!("{prefix}{secret}{suffix}")).unwrap();
            let read = read_file(root.path(), &serde_json::json!({"path":"sample.conf"}));
            assert!(!read.is_error && !read.output.contains(secret));
            let start = read.output.find("[REDACTED:").unwrap();
            let end = start + read.output[start..].find(']').unwrap() + 1;
            let marker = read.output[start..end].to_string();
            let raw = std::fs::read_to_string(&path).unwrap();
            let mut forged = marker.clone();
            let issuer = forged.rfind(':').unwrap() + 1;
            let forged_byte = if &forged[issuer..issuer + 1] == "0" {
                "1"
            } else {
                "0"
            };
            forged.replace_range(issuer..issuer + 1, forged_byte);
            let display =
                astra_text_utils::credential_redaction::redact_credentials_for_display(&raw).0;
            let rotated = "rotated-sensitive-value-0123456789";
            for (before, anchor, replace_all) in [
                (raw.clone(), marker.clone(), true),
                (raw.clone(), forged, false),
                (raw.clone(), display, false),
                (raw.replace(secret, rotated), marker.clone(), false),
                (format!("{raw}{raw}"), marker.clone(), false),
            ] {
                std::fs::write(&path, &before).unwrap();
                let rejected = str_replace(
                    root.path(),
                    &serde_json::json!({
                        "path":"sample.conf", "old_str":anchor,
                        "new_str":"<your-service-credential>", "replace_all":replace_all
                    }),
                );
                assert!(rejected.is_error);
                assert!(!rejected.output.contains(secret) && !rejected.output.contains(rotated));
                assert_eq!(std::fs::read_to_string(&path).unwrap(), before);
            }
            std::fs::write(&path, &raw).unwrap();
            let result = str_replace(
                root.path(),
                &serde_json::json!({
                    "path":"sample.conf", "old_str":marker,
                    "new_str":"<your-service-credential>"
                }),
            );
            assert!(
                !result.is_error,
                "source-issued value reference must be editable"
            );
            assert_eq!(
                std::fs::read_to_string(&path).unwrap(),
                format!("{prefix}<your-service-credential>{suffix}")
            );
        }
    }

    #[test]
    fn str_replace_resolved_marker_equal_to_new_text_is_a_noop() {
        let tmp = TempDir::new().unwrap();
        let raw = "AWS_ACCESS_KEY_ID=AKIAIOSFODNN7EXAMPLE\n";
        let path = tmp.path().join("config.conf");
        std::fs::write(&path, raw).unwrap();
        let (redacted, count) =
            astra_text_utils::credential_redaction::redact_credentials_in_text(raw);
        assert_eq!(count, 1);
        let marker = redacted
            .split_once('=')
            .and_then(|(_, value)| value.lines().next())
            .expect("marker should be present");

        let result = str_replace(
            tmp.path(),
            &serde_json::json!({
                "path": "config.conf",
                "old_str": marker,
                "new_str": "AKIAIOSFODNN7EXAMPLE"
            }),
        );
        assert!(
            result.is_error,
            "resolved no-op must not be success: {}",
            result.output
        );
        assert!(
            result.output.contains("no change needed"),
            "{}",
            result.output
        );
        assert!(
            !result.output.contains("ASTRA_TOOL_OK"),
            "{}",
            result.output
        );
        assert_eq!(std::fs::read_to_string(path).unwrap(), raw);
    }

    #[test]
    fn str_replace_routes_schema_edits_array_to_atomic_multi_edit() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("f.txt"), "alpha beta gamma").unwrap();
        let args = serde_json::json!({
            "path": "f.txt",
            "edits": [
                {"old_str": "alpha", "new_str": "ALPHA"},
                {"old_str": "gamma", "new_str": "GAMMA"}
            ]
        });

        let result = str_replace(tmp.path(), &args);

        assert!(!result.is_error, "got error: {}", result.output);
        assert_eq!(
            result
                .metadata
                .as_ref()
                .and_then(|fields| fields.get("workspace_mutation_applied"))
                .and_then(serde_json::Value::as_bool),
            Some(true),
            "a committed multi-path edit must carry the owner applied fact"
        );
        let content = std::fs::read_to_string(tmp.path().join("f.txt")).unwrap();
        assert_eq!(content, "ALPHA beta GAMMA\n");
    }

    #[test]
    fn str_replace_accepts_per_edit_paths_for_multi_file_batch() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("a.txt"), "alpha beta").unwrap();
        std::fs::write(tmp.path().join("b.txt"), "gamma delta").unwrap();
        let args = serde_json::json!({
            "edits": [
                {"path": "a.txt", "old_str": "alpha", "new_str": "ALPHA"},
                {"path": "b.txt", "old_str": "delta", "new_str": "DELTA"}
            ]
        });

        let result = str_replace(tmp.path(), &args);

        assert!(!result.is_error, "got error: {}", result.output);
        assert_eq!(
            result
                .metadata
                .as_ref()
                .and_then(|fields| fields.get("workspace_mutation_applied"))
                .and_then(serde_json::Value::as_bool),
            Some(true),
            "a committed multi-file edit must carry the owner applied fact"
        );
        assert!(
            result.output.contains("2 file(s)"),
            "multi-file summary should name the file count: {}",
            result.output
        );
        assert_eq!(
            std::fs::read_to_string(tmp.path().join("a.txt")).unwrap(),
            "ALPHA beta\n"
        );
        assert_eq!(
            std::fs::read_to_string(tmp.path().join("b.txt")).unwrap(),
            "gamma DELTA\n"
        );
    }

    #[test]
    fn str_replace_per_edit_path_batch_prevalidates_all_files_before_writing() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("a.txt"), "alpha beta").unwrap();
        std::fs::write(tmp.path().join("b.txt"), "gamma delta").unwrap();
        let args = serde_json::json!({
            "edits": [
                {"path": "a.txt", "old_str": "alpha", "new_str": "ALPHA"},
                {"path": "b.txt", "old_str": "missing", "new_str": "MISSING"}
            ]
        });

        let result = str_replace(tmp.path(), &args);

        assert!(result.is_error, "missing old_str should fail");
        assert!(
            result.output.contains("old_str not found"),
            "got: {}",
            result.output
        );
        assert_eq!(
            std::fs::read_to_string(tmp.path().join("a.txt")).unwrap(),
            "alpha beta"
        );
        assert_eq!(
            std::fs::read_to_string(tmp.path().join("b.txt")).unwrap(),
            "gamma delta"
        );
    }

    #[test]
    fn str_replace_multi_path_rejects_stale_target_before_any_commit() {
        let tmp = TempDir::new().unwrap();
        let a = tmp.path().join("a.txt");
        let b = tmp.path().join("b.txt");
        std::fs::write(&a, "alpha beta").unwrap();
        std::fs::write(&b, "gamma delta").unwrap();
        let args = serde_json::json!({
            "edits": [
                {"path": "a.txt", "old_str": "alpha", "new_str": "ALPHA"},
                {"path": "b.txt", "old_str": "gamma", "new_str": "GAMMA"}
            ]
        });

        let prepared = prepare_multi_path_edit(tmp.path(), &args).expect("prepared");
        std::fs::write(&b, "external change").unwrap();

        let result = prepared.apply_with_committed(|_| panic!("stale preparation cannot publish"));

        assert!(result.is_error, "stale target must fail: {}", result.output);
        assert!(
            result.output.contains("modified since it was read"),
            "expected stale-file diagnosis: {}",
            result.output
        );
        assert_eq!(std::fs::read_to_string(&a).unwrap(), "alpha beta");
        assert_eq!(std::fs::read_to_string(&b).unwrap(), "external change");
    }

    #[cfg(unix)]
    #[test]
    fn writes_do_not_publish_when_the_parent_cannot_be_bound_for_recovery() {
        let tmp = TempDir::new().unwrap();
        let restricted = tmp.path().join("restricted");
        std::fs::create_dir(&restricted).unwrap();
        let first = tmp.path().join("first.txt");
        let second = restricted.join("second.txt");
        let single_path = restricted.join("single.txt");
        std::fs::write(&first, "alpha").unwrap();
        std::fs::write(&second, "beta").unwrap();
        std::fs::write(&single_path, "old").unwrap();
        let single = PreparedWriteFile::from_authorized_preimage(
            single_path,
            "single.txt",
            "new",
            Some(b"old".to_vec()),
        );
        let multi = prepare_multi_path_edit(
            tmp.path(),
            &serde_json::json!({"edits":[
                {"path":"first.txt", "old_str":"alpha", "new_str":"ALPHA"},
                {"path":"restricted/second.txt", "old_str":"beta", "new_str":"BETA"}
            ]}),
        )
        .unwrap();
        // The directory can disappear after preparation. Unlike read permission,
        // this prevents binding on both Linux (which can use O_PATH) and macOS.
        let moved = tmp.path().join("moved");
        std::fs::rename(&restricted, &moved).unwrap();
        let single_result = single.apply();
        let multi_result = multi.apply();

        assert!(single_result.is_error, "{single_result:?}");
        assert!(multi_result.is_error, "{multi_result:?}");
        assert!(single_result.output.contains("Cannot bind file directory"));
        assert!(multi_result.output.contains("Cannot bind file directory"));
        assert_eq!(std::fs::read_to_string(first).unwrap(), "alpha");
        assert_eq!(
            std::fs::read_to_string(moved.join("second.txt")).unwrap(),
            "beta"
        );
        assert_eq!(
            std::fs::read_to_string(moved.join("single.txt")).unwrap(),
            "old"
        );
    }

    #[test]
    fn str_replace_multi_path_reports_partial_commit_as_quarantine_fact() {
        let tmp = TempDir::new().unwrap();
        let root = tmp.path().canonicalize().unwrap();
        let a = root.join("a.txt");
        let b = root.join("b.txt");
        std::fs::write(&a, "alpha beta").unwrap();
        std::fs::write(&b, "gamma delta").unwrap();
        let args = serde_json::json!({
            "edits": [
                {"path": "a.txt", "old_str": "alpha", "new_str": "ALPHA"},
                {"path": "b.txt", "old_str": "gamma", "new_str": "GAMMA"}
            ]
        });
        let mut prepared = prepare_multi_path_edit(&root, &args).expect("prepared");
        prepared.rename_failure_index = Some(1);
        let mut committed = Vec::new();
        let result = prepared.apply_with_committed(|edit| {
            assert_eq!(
                std::fs::read(edit.path()).unwrap(),
                edit.new_content_bytes()
            );
            committed.push((
                edit.path().to_path_buf(),
                edit.original_content_bytes().to_vec(),
            ));
        });

        assert!(result.is_error, "injected rename must fail");
        assert_eq!(committed, vec![(a.clone(), b"alpha beta".to_vec())]);
        assert_eq!(
            result
                .metadata
                .as_ref()
                .and_then(|fields| fields.get("workspace_mutation_partial"))
                .and_then(Value::as_bool),
            Some(true)
        );
        let paths = result
            .metadata
            .as_ref()
            .and_then(|fields| fields.get("workspace_mutation_partial_paths"))
            .and_then(Value::as_array)
            .expect("partial paths");
        assert_eq!(paths.len(), 1);
        assert_eq!(std::fs::read_to_string(&a).unwrap(), "ALPHA beta\n");
        assert_eq!(std::fs::read_to_string(&b).unwrap(), "gamma delta");
    }

    #[test]
    fn str_replace_batch_requires_some_path_source() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("a.txt"), "alpha beta").unwrap();
        let args = serde_json::json!({
            "edits": [
                {"old_str": "alpha", "new_str": "ALPHA"}
            ]
        });

        let result = str_replace(tmp.path(), &args);

        assert!(result.is_error);
        assert!(result.output.contains("edit[0] is missing 'path'"));
    }

    #[test]
    fn str_replace_rejects_replacements_alias() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("f.txt"), "one two three").unwrap();
        let args = serde_json::json!({
            "path": "f.txt",
            "replacements": [
                {"original_text": "one", "new_text": "ONE"},
                {"original_text": "three", "new_text": "THREE"}
            ]
        });

        let result = str_replace(tmp.path(), &args);

        assert!(result.is_error, "alias must be rejected");
        assert!(result.output.contains("unknown field 'replacements'"));
        let content = std::fs::read_to_string(tmp.path().join("f.txt")).unwrap();
        assert_eq!(content, "one two three");
    }

    #[test]
    fn str_replace_rejects_string_edits_payload() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("f.txt"), "red green blue").unwrap();
        let args = serde_json::json!({
            "path": "f.txt",
            "edits": r#"[{"old_str":"red","new_str":"RED"},{"old_str":"blue","new_str":"BLUE"}]"#
        });

        let result = str_replace(tmp.path(), &args);

        assert!(result.is_error, "string edits payload must be rejected");
        assert!(result.output.contains("'edits' must be an array"));
        let content = std::fs::read_to_string(tmp.path().join("f.txt")).unwrap();
        assert_eq!(content, "red green blue");
    }

    #[test]
    fn str_replace_rejects_top_level_single_fields_with_edits() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("f.txt"), "red green blue").unwrap();
        let args = serde_json::json!({
            "path": "f.txt",
            "old_str": "red",
            "new_str": "RED",
            "edits": [
                {"old_str": "blue", "new_str": "BLUE"}
            ]
        });

        let result = str_replace(tmp.path(), &args);

        assert!(result.is_error, "mixed edit modes must be rejected");
        assert!(result.output.contains("mutually exclusive"));
        let content = std::fs::read_to_string(tmp.path().join("f.txt")).unwrap();
        assert_eq!(content, "red green blue");
    }

    #[test]
    fn str_replace_rejects_unknown_edit_fields() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("f.txt"), "red green blue").unwrap();
        let args = serde_json::json!({
            "path": "f.txt",
            "edits": [
                {"old_str": "red", "new_str": "RED", "comment": "legacy note"}
            ]
        });

        let result = str_replace(tmp.path(), &args);

        assert!(result.is_error, "unknown edit fields must be rejected");
        assert!(result.output.contains("unknown field 'comment'"));
        assert!(result.output.contains("str_replace.edits[0]"));
        assert!(!result.output.contains("unknown field 'path'"));
        let content = std::fs::read_to_string(tmp.path().join("f.txt")).unwrap();
        assert_eq!(content, "red green blue");
    }

    #[test]
    fn str_replace_text_extensions_get_trailing_newline() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("lib.rs"), "fn main() {}").unwrap();
        let args = serde_json::json!({"path": "lib.rs", "old_str": "main", "new_str": "run"});

        let result = str_replace(tmp.path(), &args);

        assert!(!result.is_error, "got error: {}", result.output);
        let content = std::fs::read_to_string(tmp.path().join("lib.rs")).unwrap();
        assert!(
            content.ends_with('\n'),
            "missing trailing newline: {content:?}"
        );
    }

    #[test]
    fn str_replace_rejects_new_rust_parse_errors_by_default() {
        let tmp = TempDir::new().unwrap();
        let original = "fn main() {\n    println!(\"ok\");\n}\n";
        std::fs::write(tmp.path().join("main.rs"), original).unwrap();
        let args = serde_json::json!({
            "path": "main.rs",
            "old_str": "println!(\"ok\");",
            "new_str": "println!(\"ok);"
        });

        let result = str_replace(tmp.path(), &args);

        assert!(result.is_error, "invalid Rust edit should be rejected");
        assert!(
            result.output.contains("structural validation"),
            "got: {}",
            result.output
        );
        let content = std::fs::read_to_string(tmp.path().join("main.rs")).unwrap();
        assert_eq!(content, original);
    }

    #[test]
    fn str_replace_rejects_comment_line_loss_by_default() {
        let tmp = TempDir::new().unwrap();
        let original = "/// One\n/// Two\n/// Three\npub fn thing() {}\n";
        std::fs::write(tmp.path().join("lib.rs"), original).unwrap();
        let args = serde_json::json!({
            "path": "lib.rs",
            "old_str": original,
            "new_str": "/// One\n/// Three\npub fn thing() {}\n"
        });

        let batch = serde_json::json!({"path":"lib.rs", "edits":[
            {"old_str":"thing", "new_str":"renamed"},
            {"old_str":"/// Two\n", "new_str":""}
        ]});
        for edit in [&args, &batch] {
            let result = str_replace(tmp.path(), edit);
            assert!(result.is_error, "doc-comment loss should be rejected");
            assert!(
                result.output.contains("comment/doc-comment"),
                "{}",
                result.output
            );
            let metadata = result.metadata.unwrap();
            let evidence: astra_core::ToolFailureEvidence =
                serde_json::from_value(metadata["recovery_evidence"].clone()).unwrap();
            assert_eq!(evidence.kind, astra_core::ErrorKind::ToolInvalidArgs);
            assert_eq!(
                evidence.recovery_actions,
                vec![astra_core::ToolRecoveryAction::CorrectArguments]
            );
            assert_eq!(metadata["workspace_mutation_applied"], false);
            assert_eq!(
                std::fs::read_to_string(tmp.path().join("lib.rs")).unwrap(),
                original
            );
        }
    }

    #[test]
    fn str_replace_allows_structural_change_when_explicitly_requested() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(
            tmp.path().join("main.rs"),
            "fn main() {\n    println!(\"ok\");\n}\n",
        )
        .unwrap();
        let args = serde_json::json!({
            "path": "main.rs",
            "old_str": "println!(\"ok\");",
            "new_str": "println!(\"ok);",
            "allow_structural_change": true
        });

        let result = str_replace(tmp.path(), &args);

        assert!(
            !result.is_error,
            "explicit bypass should allow edit: {}",
            result.output
        );
        let content = std::fs::read_to_string(tmp.path().join("main.rs")).unwrap();
        assert!(content.contains("println!(\"ok);"));
    }

    #[test]
    fn str_replace_multiple_matches() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("f.txt"), "aaa").unwrap();
        let args = serde_json::json!({"path": "f.txt", "old_str": "a", "new_str": "b"});
        let result = str_replace(tmp.path(), &args);
        assert!(result.is_error);
        assert!(result.output.contains("3 times"));
    }

    #[test]
    fn str_replace_falls_back_to_whitespace_normalized_match() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(
            tmp.path().join("f.txt"),
            "  fn hello() {\n    println!(\"hi\");\n  }\n",
        )
        .unwrap();
        let args = serde_json::json!({
            "path": "f.txt",
            "old_str": "fn hello() {\n  println!(\"hi\");\n}",
            "new_str": "fn hello() {\n  println!(\"bye\");\n}"
        });
        let result = str_replace(tmp.path(), &args);
        assert!(!result.is_error, "got error: {}", result.output);
        assert!(
            result.output.contains("line-trimmed"),
            "expected line-trimmed strategy, got: {}",
            result.output
        );
        let content = std::fs::read_to_string(tmp.path().join("f.txt")).unwrap();
        assert!(content.contains("println!(\"bye\");"), "got: {content}");
    }

    #[test]
    fn str_replace_not_found_hint_whitespace_branch_emits_signal_only() {
        let content =
            "  fn big() {\n    a();\n    b();\n    c();\n    d();\n    e();\n    f();\n  }\n";
        let old_str = "fn big() {\n  a();\n  b();\n  c();\n  d();\n  e();\n  f();\n}";
        let msg = str_replace_not_found_hint("f.txt", content, old_str);
        assert!(
            msg.contains("whitespace_normalized_match: true"),
            "got: {msg}"
        );
        // Hint must NOT echo file content — model already has it from prior read_file
        assert!(
            !msg.contains("Actual file content"),
            "hint should not echo file content, got: {msg}"
        );
        assert!(
            !msg.contains("f();"),
            "hint should not echo file lines, got: {msg}"
        );
    }

    #[test]
    fn str_replace_not_found_reports_whitespace_hint() {
        let msg = str_replace_not_found_hint(
            "f.txt",
            "  fn hello() {\n    println!(\"hi\");\n  }\n",
            "fn hello() {\n  println!(\"hi\");\n}",
        );
        assert!(
            msg.contains("whitespace_normalized_match: true"),
            "got: {msg}"
        );
        assert!(msg.contains("first_line_at: L1"), "got: {msg}");
    }

    #[test]
    fn str_replace_quote_normalized_match_preserves_file_quote_style() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("f.txt"), "let x = \u{201C}hello\u{201D};").unwrap();
        let args = serde_json::json!({
            "path": "f.txt",
            "old_str": "let x = \"hello\";",
            "new_str": "let x = \"world\";"
        });
        let result = str_replace(tmp.path(), &args);
        assert!(!result.is_error, "got error: {}", result.output);
        let content = std::fs::read_to_string(tmp.path().join("f.txt")).unwrap();
        assert_eq!(content, "let x = \u{201C}world\u{201D};\n");
    }

    #[test]
    fn str_replace_dry_run_shows_diff_without_writing() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("f.txt"), "line1\nline2\nline3\n").unwrap();
        let args = serde_json::json!({
            "path": "f.txt",
            "old_str": "line2",
            "new_str": "REPLACED",
            "dry_run": true
        });
        let result = str_replace(tmp.path(), &args);
        assert!(!result.is_error, "got error: {}", result.output);
        assert!(
            result.output.contains("[DRY RUN]"),
            "got: {}",
            result.output
        );
        assert!(result.output.contains("-line2"), "got: {}", result.output);
        assert!(
            result.output.contains("+REPLACED"),
            "got: {}",
            result.output
        );
        let content = std::fs::read_to_string(tmp.path().join("f.txt")).unwrap();
        assert_eq!(content, "line1\nline2\nline3\n");
    }

    #[test]
    fn str_replace_rejects_identical_single_edit() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("f.txt"), "same\n").unwrap();
        let args = serde_json::json!({
            "path": "f.txt",
            "old_str": "same",
            "new_str": "same"
        });
        let result = str_replace(tmp.path(), &args);
        assert!(result.is_error);
        assert!(
            result.output.contains("STR_REPLACE FAILED"),
            "got: {}",
            result.output
        );
        assert!(
            result.output.contains("no change needed"),
            "got: {}",
            result.output
        );
        let content = std::fs::read_to_string(tmp.path().join("f.txt")).unwrap();
        assert_eq!(content, "same\n");
    }

    #[test]
    fn str_replace_rejects_empty_anchor_before_scanning_file() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("f.txt"), "alpha beta\n").unwrap();
        let args = serde_json::json!({
            "path": "f.txt",
            "old_str": "",
            "new_str": "replacement"
        });

        let result = str_replace(tmp.path(), &args);

        assert!(result.is_error);
        assert!(result.output.contains("STR_REPLACE FAILED"));
        assert!(
            result.output.contains("old_str is empty"),
            "{}",
            result.output
        );
        assert!(
            !result.output.contains("found ") && !result.output.contains("times"),
            "empty anchor should be rejected before match counting: {}",
            result.output
        );
        let content = std::fs::read_to_string(tmp.path().join("f.txt")).unwrap();
        assert_eq!(content, "alpha beta\n");
    }

    #[test]
    fn multi_edit_rejects_empty_anchor_before_noop_check() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("f.txt"), "alpha beta\n").unwrap();
        let args = serde_json::json!({
            "path": "f.txt",
            "edits": [
                {"old_str": "", "new_str": ""}
            ]
        });

        let result = multi_edit(tmp.path(), &args);

        assert!(result.is_error);
        assert!(
            result.output.contains("old_str is empty"),
            "{}",
            result.output
        );
        assert!(
            !result.output.contains("no-op"),
            "empty anchor should report an invalid anchor, not a no-op: {}",
            result.output
        );
        let content = std::fs::read_to_string(tmp.path().join("f.txt")).unwrap();
        assert_eq!(content, "alpha beta\n");
    }

    #[test]
    fn str_replace_replace_all_fuzzy_ambiguous_does_not_partially_apply() {
        let tmp = TempDir::new().unwrap();
        let original = "  fn hi() {\n    a();\n  }\n\n\tfn hi() {\n\t  a();\n\t}\n";
        std::fs::write(tmp.path().join("f.txt"), original).unwrap();
        let args = serde_json::json!({
            "path": "f.txt",
            "old_str": "fn hi() {\n  a();\n}",
            "new_str": "fn bye() {\n  b();\n}",
            "replace_all": true
        });
        let result = str_replace(tmp.path(), &args);
        assert!(result.is_error, "got success: {}", result.output);
        let content = std::fs::read_to_string(tmp.path().join("f.txt")).unwrap();
        assert_eq!(content, original);
    }

    // ─── Issue #1: replace_all + quote-normalized should replace all ────
    #[test]
    fn str_replace_replace_all_quote_normalized_replaces_all_occurrences() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(
            tmp.path().join("f.txt"),
            "let a = \u{201C}hello\u{201D};\nlet b = \u{201C}hello\u{201D};\n",
        )
        .unwrap();
        let args = serde_json::json!({
            "path": "f.txt",
            "old_str": "\"hello\"",
            "new_str": "\"world\"",
            "replace_all": true
        });
        let result = str_replace(tmp.path(), &args);
        assert!(!result.is_error, "got error: {}", result.output);
        let content = std::fs::read_to_string(tmp.path().join("f.txt")).unwrap();
        assert_eq!(
            content,
            "let a = \u{201C}world\u{201D};\nlet b = \u{201C}world\u{201D};\n"
        );
    }

    #[test]
    fn str_replace_not_found_hint_first_line_match_branch() {
        let msg = str_replace_not_found_hint(
            "f.txt",
            "fn foo() {\n    bar();\n    baz();\n}\n",
            "fn foo() {\n    bar();\n    qux();\n}",
        );
        assert!(msg.contains("first_line_at:"), "got: {msg}");
        assert!(
            !msg.contains("Actual file content"),
            "hint should not echo file content, got: {msg}"
        );
    }

    #[test]
    fn str_replace_not_found_hint_generic_fallback() {
        let msg = str_replace_not_found_hint(
            "f.txt",
            "totally different content\nno matches at all\n",
            "something completely unrelated",
        );
        assert!(msg.contains("no_partial_match: true"), "got: {msg}");
        assert!(msg.contains("Do NOT blindly retry"), "got: {msg}");
    }

    #[test]
    fn str_replace_not_found_hint_individual_lines_branch() {
        let msg = str_replace_not_found_hint("f.txt", "aaa\nbbb\nccc\n", "aaa\nXXX\nccc");
        assert!(
            msg.contains("individual_line_match_ratio: 2/3"),
            "got: {msg}"
        );
    }

    // ─── Missing coverage: dry_run + fuzzy match ────────────────────────
    #[test]
    fn str_replace_dry_run_fuzzy_match_does_not_write() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(
            tmp.path().join("f.txt"),
            "  fn hello() {\n    println!(\"hi\");\n  }\n",
        )
        .unwrap();
        let args = serde_json::json!({
            "path": "f.txt",
            "old_str": "fn hello() {\n  println!(\"hi\");\n}",
            "new_str": "fn hello() {\n  println!(\"bye\");\n}",
            "dry_run": true
        });
        let result = str_replace(tmp.path(), &args);
        assert!(!result.is_error, "got error: {}", result.output);
        assert!(
            result.output.contains("[DRY RUN]"),
            "got: {}",
            result.output
        );
        let content = std::fs::read_to_string(tmp.path().join("f.txt")).unwrap();
        assert_eq!(
            content, "  fn hello() {\n    println!(\"hi\");\n  }\n",
            "file should not be modified"
        );
    }

    // ─── Missing coverage: replace_all + dry_run ────────────────────────
    #[test]
    fn str_replace_replace_all_dry_run_shows_all_changes() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("f.txt"), "aaa\nbbb\naaa\nbbb\n").unwrap();
        let args = serde_json::json!({
            "path": "f.txt",
            "old_str": "aaa",
            "new_str": "ZZZ",
            "replace_all": true,
            "dry_run": true
        });
        let result = str_replace(tmp.path(), &args);
        assert!(!result.is_error, "got error: {}", result.output);
        assert!(
            result.output.contains("[DRY RUN]"),
            "got: {}",
            result.output
        );
        assert!(result.output.contains("-aaa"), "got: {}", result.output);
        assert!(result.output.contains("+ZZZ"), "got: {}", result.output);
        let content = std::fs::read_to_string(tmp.path().join("f.txt")).unwrap();
        assert_eq!(
            content, "aaa\nbbb\naaa\nbbb\n",
            "file should not be modified"
        );
    }

    // ─── replace_all exact match (non-fuzzy) ──────────────────────────
    #[test]
    fn str_replace_replace_all_exact_match() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("f.txt"), "aaa\nbbb\naaa\n").unwrap();
        let args = serde_json::json!({
            "path": "f.txt",
            "old_str": "aaa",
            "new_str": "ZZZ",
            "replace_all": true
        });
        let result = str_replace(tmp.path(), &args);
        assert!(!result.is_error, "got error: {}", result.output);
        assert!(
            result.output.contains("2 occurrences"),
            "expected occurrence count, got: {}",
            result.output
        );
        let content = std::fs::read_to_string(tmp.path().join("f.txt")).unwrap();
        assert_eq!(content, "ZZZ\nbbb\nZZZ\n");
    }

    // ─── dry_run + quote-normalized fuzzy match ─────────────────────────
    #[test]
    fn str_replace_dry_run_quote_normalized_does_not_write() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("f.txt"), "let x = \u{201C}hello\u{201D};").unwrap();
        let args = serde_json::json!({
            "path": "f.txt",
            "old_str": "let x = \"hello\";",
            "new_str": "let x = \"world\";",
            "dry_run": true
        });
        let result = str_replace(tmp.path(), &args);
        assert!(!result.is_error, "got error: {}", result.output);
        assert!(
            result.output.contains("[DRY RUN]"),
            "got: {}",
            result.output
        );
        let content = std::fs::read_to_string(tmp.path().join("f.txt")).unwrap();
        assert_eq!(content, "let x = \u{201C}hello\u{201D};");
    }

    // ─── not-found hint: empty first line of old_str ────────────────────
    #[test]
    fn str_replace_not_found_hint_empty_first_line() {
        let msg = str_replace_not_found_hint("f.txt", "some content\n", "  \nactual code");
        assert!(msg.contains("old_str not found"), "got: {msg}");
    }

    #[test]
    fn str_replace_not_found_hint_no_individual_line_matches() {
        let msg =
            str_replace_not_found_hint("f.txt", "real content here\n", "xxxxxxx\nyyyyyyy\nzzzzzzz");
        assert!(
            msg.contains("no_partial_match: true"),
            "expected generic fallback, got: {msg}"
        );
        assert!(!msg.contains("individual_line_match_ratio"), "got: {msg}");
    }

    // ─── unified_diff edge cases ────────────────────────────────────────
    #[test]
    fn raw_diff_preserves_newlines_and_bounds_unicode_previews() {
        for (old, new) in [("", "one\n"), ("one\n", ""), ("one", "one\n")] {
            let rendered = unified_diff_raw(old, new, Path::new("nested/change.txt"));
            assert!(rendered.starts_with("--- a/change.txt\n+++ b/change.txt\n"));
            assert!(!rendered.contains("(no changes)"));
            assert!(!rendered.contains("[DRY RUN]"));
            assert!(!rendered.contains("nested/"));
        }
        let rendered = unified_diff_raw("", &"记忆".repeat(20_000), Path::new("large.txt"));
        assert!(rendered.len() <= 64 * 1024 + 80);
        assert!(rendered.ends_with("... (diff preview truncated; not an applicable patch)\n"));
        assert!(!rendered.contains('\u{fffd}'));
    }

    #[test]
    fn unified_diff_groups_removed_then_added_lines() {
        let old = "ctx\nold1\nold2\nctx\n";
        let new = "ctx\nnew1\nnew2\nctx\n";
        let diff = unified_diff(old, new, "test.txt");
        let minus_pos = diff.find("-old1").unwrap();
        let minus2_pos = diff.find("-old2").unwrap();
        let plus_pos = diff.find("+new1").unwrap();
        assert!(
            minus2_pos < plus_pos,
            "expected grouped -/+ lines, got:\n{diff}"
        );
        assert!(
            minus2_pos > minus_pos,
            "minus lines out of order in:\n{diff}"
        );
    }

    #[test]
    fn unified_diff_no_changes_shows_no_changes() {
        let content = "line1\nline2\n";
        let diff = unified_diff(content, content, "same.txt");
        assert!(diff.contains("(no changes)"), "got:\n{diff}");
    }

    #[test]
    fn unified_diff_added_lines() {
        let old = "a\nb\n";
        let new = "a\nb\nc\n";
        let diff = unified_diff(old, new, "add.txt");
        assert!(diff.contains("+c"), "got:\n{diff}");
    }

    #[test]
    fn unified_diff_removed_lines() {
        let old = "a\nb\nc\n";
        let new = "a\nb\n";
        let diff = unified_diff(old, new, "rm.txt");
        assert!(diff.contains("-c"), "got:\n{diff}");
    }

    #[test]
    fn unified_diff_includes_context_lines() {
        let old = "a\nb\nc\nd\ne\nf\ng\nh\n";
        let new = "a\nb\nc\nd\nX\nf\ng\nh\n";
        let diff = unified_diff(old, new, "ctx.txt");
        assert!(diff.contains(" b"), "expected context before, got:\n{diff}");
        assert!(diff.contains(" f"), "expected context after, got:\n{diff}");
        assert!(diff.contains("-e"), "got:\n{diff}");
        assert!(diff.contains("+X"), "got:\n{diff}");
    }

    // ─── Issue #1: unified_diff insertion should not shift subsequent lines ──
    #[test]
    fn unified_diff_insertion_does_not_shift_subsequent_lines() {
        let old = "a\nb\nc\nd\n";
        let new = "a\nb\nINSERTED\nc\nd\n";
        let diff = unified_diff(old, new, "ins.txt");
        // Only the inserted line should appear as +, c and d should be context
        assert!(diff.contains("+INSERTED"), "got:\n{diff}");
        // c and d must NOT appear as changed lines
        assert!(
            !diff.contains("-c"),
            "c should not be removed, got:\n{diff}"
        );
        assert!(
            !diff.contains("-d"),
            "d should not be removed, got:\n{diff}"
        );
    }

    #[test]
    fn unified_diff_deletion_does_not_shift_subsequent_lines() {
        let old = "a\nb\nDELETED\nc\nd\n";
        let new = "a\nb\nc\nd\n";
        let diff = unified_diff(old, new, "del.txt");
        assert!(diff.contains("-DELETED"), "got:\n{diff}");
        assert!(
            !diff.contains("-c"),
            "c should not be removed, got:\n{diff}"
        );
        assert!(!diff.contains("+c"), "c should not be added, got:\n{diff}");
    }

    #[test]
    fn unified_diff_hunk_header_counts_match_actual_lines() {
        let old = "a\nb\nc\nd\ne\n";
        let new = "a\nb\nX\nY\nd\ne\n";
        let diff = unified_diff(old, new, "hdr.txt");
        // Parse the @@ line and verify counts match actual - and + lines (+ context)
        for line in diff.lines() {
            if line.starts_with("@@") {
                let parts: Vec<&str> = line.split_whitespace().collect();
                let old_spec = parts[1]; // e.g. "-1,5"
                let new_spec = parts[2]; // e.g. "+1,6"
                let old_count: usize = old_spec.split(',').nth(1).unwrap().parse().unwrap();
                let new_count: usize = new_spec.split(',').nth(1).unwrap().parse().unwrap();
                // Count actual lines in the hunk
                let hunk_lines: Vec<&str> = diff
                    .lines()
                    .skip_while(|l| !l.starts_with("@@"))
                    .skip(1)
                    .collect();
                let actual_old = hunk_lines
                    .iter()
                    .filter(|l| l.starts_with(' ') || l.starts_with('-'))
                    .count();
                let actual_new = hunk_lines
                    .iter()
                    .filter(|l| l.starts_with(' ') || l.starts_with('+'))
                    .count();
                assert_eq!(
                    old_count, actual_old,
                    "old count in header ({old_count}) != actual old lines ({actual_old}), diff:\n{diff}"
                );
                assert_eq!(
                    new_count, actual_new,
                    "new count in header ({new_count}) != actual new lines ({actual_new}), diff:\n{diff}"
                );
                break;
            }
        }
    }

    #[test]
    fn unified_diff_large_file_preserves_the_changed_line() {
        let line_count = 4100;
        let old_lines: Vec<String> = (0..line_count).map(|i| format!("line {i}")).collect();
        let mut new_lines = old_lines.clone();
        new_lines[line_count / 2] = "CHANGED".to_string();
        let old = old_lines.join("\n");
        let new = new_lines.join("\n");
        let diff = unified_diff(&old, &new, "big.txt");
        assert!(
            diff.contains("[DRY RUN]"),
            "got:\n{}",
            &diff[..200.min(diff.len())]
        );
        assert!(
            diff.contains("+CHANGED"),
            "got:\n{}",
            &diff[..500.min(diff.len())]
        );
    }

    #[test]
    fn unified_diff_insertion_preserves_unchanged_neighbors() {
        let old = "a\nb\nc\nd\n";
        let new = "a\nb\nINSERTED\nc\nd\n";
        let diff = unified_diff(old, new, "small.txt");
        assert!(diff.contains("+INSERTED"), "got:\n{diff}");
        // LCS correctly identifies insertion — c should not appear as changed
        assert!(
            !diff.contains("-c"),
            "LCS should handle insertion correctly, got:\n{diff}"
        );
    }

    // ─── Issue #3: pure-insert hunk should reference correct old line ───
    #[test]
    fn unified_diff_pure_insert_hunk_references_adjacent_old_line() {
        // Use a file long enough that context(3) doesn't cover the start
        let old = "1\n2\n3\n4\n5\n6\n7\n8\n9\n10\n";
        let new = "1\n2\n3\n4\n5\n6\n7\nINSERTED\n8\n9\n10\n";
        let diff = unified_diff(old, new, "ins.txt");
        assert!(diff.contains("+INSERTED"), "got:\n{diff}");
        for line in diff.lines() {
            if line.starts_with("@@") {
                let parts: Vec<&str> = line.split_whitespace().collect();
                let old_spec = parts[1]; // e.g. "-5,6"
                let old_start: usize = old_spec[1..].split(',').next().unwrap().parse().unwrap();
                // Insertion is between old line 7 and 8. With context=3, hunk should start
                // around line 5 (7-3+1), not line 1.
                assert!(
                    old_start >= 4,
                    "old_start should reference nearby context, not line 1, got: {line}"
                );
                break;
            }
        }
    }

    #[test]
    fn str_replace_not_found_hint_first_line_does_not_echo_file_content() {
        let content = "header\nfn foo() {\n    bar();\n    baz();\n}\nfooter\n";
        let old_str = "fn foo() {\n    bar();\n    qux();\n}";
        let msg = str_replace_not_found_hint("f.txt", content, old_str);

        assert!(msg.contains("first_line_at:"), "got: {msg}");
        assert!(
            !msg.contains("Actual file content"),
            "hint must not echo file content, got: {msg}"
        );
        assert!(
            !msg.contains("header"),
            "hint must not echo file lines, got: {msg}"
        );
        assert!(
            !msg.contains("footer"),
            "hint must not echo file lines, got: {msg}"
        );
    }

    // ─── Issue #2: replace_all + mixed curly-quote forms → specific error ──
    #[test]
    fn str_replace_replace_all_mixed_curly_quotes_gives_specific_error() {
        let tmp = TempDir::new().unwrap();
        // Two occurrences with different curly-quote forms: \u{201C}a\u{201D} vs \u{201C}a\u{201C}
        std::fs::write(
            tmp.path().join("f.txt"),
            "say \u{201C}a\u{201D} and \u{201C}a\u{201C} done",
        )
        .unwrap();
        let args = serde_json::json!({
            "path": "f.txt",
            "old_str": "\"a\"",
            "new_str": "\"b\"",
            "replace_all": true
        });
        let result = str_replace(tmp.path(), &args);
        assert!(
            result.is_error,
            "should error on mixed curly-quote forms with replace_all, got: {}",
            result.output
        );
        assert!(
            result.output.contains("curly quote"),
            "error should mention curly quotes, got: {}",
            result.output
        );
    }

    #[test]
    fn delete_file_basic() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("del.txt"), "x").unwrap();
        let args = serde_json::json!({"path": "del.txt"});
        let result = delete_file(tmp.path(), &args);
        assert!(!result.is_error);
        assert!(!tmp.path().join("del.txt").exists());
    }

    #[tokio::test]
    async fn path_candidate_budget_counts_empty_directories() {
        let tmp = TempDir::new().unwrap();
        for index in 0..3 {
            std::fs::create_dir(tmp.path().join(format!("dir-{index}"))).unwrap();
        }
        let error = workspace_file_identity_candidates(
            tmp.path(),
            "missing.txt",
            "read_file",
            2,
            FileDiscovery::Cooperative(None),
        )
        .await
        .unwrap_err();
        assert!(
            error.output.contains("workspace path search limit"),
            "{}",
            error.output
        );
        let metadata = error.metadata.unwrap();
        let evidence: astra_core::ToolFailureEvidence =
            serde_json::from_value(metadata["recovery_evidence"].clone()).unwrap();
        assert_eq!(evidence.kind, astra_core::ErrorKind::ResourceLimit);
        assert_eq!(evidence.cause, astra_core::ToolFailureCause::ScopeTooBroad);
        assert_eq!(metadata["execution_started"], false);
        assert!(
            workspace_file_identity_candidates(
                tmp.path(),
                "missing.txt",
                "read_file",
                3,
                FileDiscovery::Cooperative(None)
            )
            .await
            .unwrap()
            .is_empty()
        );
    }

    #[tokio::test]
    async fn path_candidate_traversal_checks_deadline_and_cancellation() {
        let error = check_path_candidate_budget(
            "read_file",
            Instant::now(),
            FileDiscovery::Cooperative(None),
        )
        .unwrap_err();
        assert!(
            error.output.contains("workspace path search limit"),
            "{}",
            error.output
        );
        let tmp = TempDir::new().unwrap();
        let cancel = CancellationToken::new();
        cancel.cancel();
        let error = workspace_file_identity_candidates(
            tmp.path(),
            "missing.txt",
            "read_file",
            2,
            FileDiscovery::Cooperative(Some(&cancel)),
        )
        .await
        .unwrap_err();
        assert!(
            error.output.to_lowercase().contains("cancel"),
            "{}",
            error.output
        );
    }

    #[test]
    fn list_dir_basic() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("a.txt"), "").unwrap();
        std::fs::create_dir(tmp.path().join("sub")).unwrap();
        let args = serde_json::json!({"path": "."});
        let result = list_dir(tmp.path(), &args);
        assert!(result.output.contains("a.txt"));
        assert!(result.output.contains("sub/"));
    }

    #[test]
    fn list_dir_surfaces_generic_companion_artifact_advisory() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("source.bin"), [0_u8, 1, 2]).unwrap();
        std::fs::write(tmp.path().join("source.bin-journal"), [3_u8, 4, 5]).unwrap();
        let result = list_dir(tmp.path(), &serde_json::json!({"path": "."}));
        assert!(!result.is_error);
        assert!(result.output.contains("source.bin"));
        assert!(result.output.contains("source.bin-journal"));
        assert!(result.output.contains("related source/companion artifacts"));
        assert!(result.output.contains("copy and checksum"));
    }

    #[test]
    fn list_dir_reports_all_delimited_prefixes_in_sorted_order() {
        let tmp = TempDir::new().unwrap();
        for name in [
            "数据~backup",
            "data.db-wal",
            "data.db",
            "数据",
            "data_db",
            "data",
        ] {
            std::fs::write(tmp.path().join(name), "").unwrap();
        }
        std::fs::create_dir(tmp.path().join("data.db-wal-shm")).unwrap();
        let result = list_dir(tmp.path(), &serde_json::json!({}));
        assert!(
            result
                .output
                .contains("artifacts detected (data, data.db, 数据)"),
            "{}",
            result.output
        );
    }

    #[test]
    fn list_dir_does_not_warn_for_unrelated_names() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("source.bin"), [0_u8, 1, 2]).unwrap();
        std::fs::write(tmp.path().join("source.txt"), [3_u8, 4, 5]).unwrap();
        let result = list_dir(tmp.path(), &serde_json::json!({"path": "."}));
        assert!(!result.output.contains("related source/companion artifacts"));
    }

    #[cfg(unix)]
    #[test]
    fn resolve_path_allows_existing_path_under_workspace_alias() {
        let real_root = TempDir::new().unwrap();
        let alias_parent = TempDir::new().unwrap();
        let alias_root = alias_parent.path().join("workspace-alias");
        std::os::unix::fs::symlink(real_root.path(), &alias_root).unwrap();

        let file = real_root.path().join("nested.txt");
        std::fs::write(&file, "hello").unwrap();

        let resolved = resolve_path(&alias_root, "nested.txt").unwrap();
        assert_eq!(resolved, file.canonicalize().unwrap());
    }

    #[test]
    fn canonical_path_policy_blocks_credential_files_before_reading() {
        let root = TempDir::new().unwrap();
        std::fs::write(root.path().join("config.env"), "SYNTHETIC_CREDENTIAL_FILE").unwrap();
        let result = read_file(root.path(), &serde_json::json!({"path":"config.env"}));
        assert!(result.is_error);
        assert!(
            result
                .output
                .contains("blocked as a sensitive credential path")
        );
        assert!(!result.output.contains("SYNTHETIC_CREDENTIAL_FILE"));
    }

    #[test]
    fn path_traversal_blocked() {
        let tmp = TempDir::new().unwrap();
        let args = serde_json::json!({"path": "../outside-marker"});
        let result = read_file(tmp.path(), &args);
        assert!(result.is_error);
        assert!(result.output.contains("SANDBOX_DENIED"));
    }

    #[test]
    fn multi_edit_applies_all() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("f.txt"), "aaa bbb ccc").unwrap();
        let args = serde_json::json!({
            "path": "f.txt",
            "edits": [
                {"old_str": "aaa", "new_str": "AAA"},
                {"old_str": "ccc", "new_str": "CCC"}
            ]
        });
        let result = multi_edit(tmp.path(), &args);
        assert!(!result.is_error);
        let content = std::fs::read_to_string(tmp.path().join("f.txt")).unwrap();
        assert_eq!(content, "AAA bbb CCC\n");
    }

    #[test]
    fn multi_edit_aborts_on_missing() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("f.txt"), "aaa bbb").unwrap();
        let args = serde_json::json!({
            "path": "f.txt",
            "edits": [
                {"old_str": "aaa", "new_str": "AAA"},
                {"old_str": "zzz", "new_str": "ZZZ"}
            ]
        });
        let result = multi_edit(tmp.path(), &args);
        assert!(result.is_error);
        assert!(
            result.output.contains("STR_REPLACE FAILED"),
            "got: {}",
            result.output
        );
        assert!(
            result.output.contains("edit[1] old_str not found"),
            "got: {}",
            result.output
        );
        assert!(
            result.output.contains("no_partial_match: true"),
            "got: {}",
            result.output
        );
        // Original file should be unchanged (atomic)
        let content = std::fs::read_to_string(tmp.path().join("f.txt")).unwrap();
        assert_eq!(content, "aaa bbb");
    }

    #[test]
    fn multi_edit_resolves_unique_whitespace_anchor() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(
            tmp.path().join("f.txt"),
            "  fn hello() {\n    println!(\"hi\");\n  }\n",
        )
        .unwrap();
        let args = serde_json::json!({
            "path": "f.txt",
            "edits": [{
                "old_str": "fn hello() {\n  println!(\"hi\");\n}",
                "new_str": "fn hello() {}"
            }]
        });

        let result = multi_edit(tmp.path(), &args);
        assert!(!result.is_error, "{}", result.output);
        assert_eq!(
            std::fs::read_to_string(tmp.path().join("f.txt")).unwrap(),
            "fn hello() {}\n"
        );
    }

    #[test]
    fn multi_edit_dry_run() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("f.txt"), "foo bar").unwrap();
        let args = serde_json::json!({
            "path": "f.txt",
            "edits": [{"old_str": "foo", "new_str": "baz"}],
            "dry_run": true
        });
        let result = multi_edit(tmp.path(), &args);
        assert!(!result.is_error);
        assert!(result.output.contains("Dry run"));
        // File unchanged
        let content = std::fs::read_to_string(tmp.path().join("f.txt")).unwrap();
        assert_eq!(content, "foo bar");
    }

    #[test]
    fn multi_edit_rejects_ambiguous() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("f.txt"), "aaa aaa").unwrap();
        let args = serde_json::json!({
            "path": "f.txt",
            "edits": [{"old_str": "aaa", "new_str": "bbb"}]
        });
        let result = multi_edit(tmp.path(), &args);
        assert!(result.is_error);
        assert!(result.output.contains("2 times"));
    }

    // ── Sandbox allowed_paths tests ──

    #[test]
    fn resolve_path_allows_tmp_by_default() {
        let workspace = tempfile::tempdir().unwrap();
        let result = resolve_path(workspace.path(), "/tmp/test_file.txt");
        assert!(
            result.is_ok(),
            "resolve_path must allow /tmp (default allowed path): {:?}",
            result
        );
    }

    #[test]
    fn resolve_path_allows_platform_temp_dir_by_default() {
        let workspace = tempfile::tempdir().unwrap();
        let temp_file = std::env::temp_dir().join("astra-default-allowed-temp.txt");
        let result = resolve_path(workspace.path(), &temp_file.to_string_lossy());
        assert!(
            result.is_ok(),
            "resolve_path must allow the platform temp dir by default: {:?}",
            result
        );
    }

    #[test]
    fn resolve_path_sandboxed_denies_tmp_with_empty_allowed() {
        let workspace = tempfile::tempdir().unwrap();
        let result = resolve_path_sandboxed(workspace.path(), "/tmp/test_file.txt", &[]);
        assert!(result.is_err(), "empty allowed_paths must deny /tmp");
        assert!(result.unwrap_err().contains("SANDBOX_DENIED"));
    }

    #[test]
    fn resolve_path_sandboxed_allows_tmp_when_configured() {
        let workspace = tempfile::tempdir().unwrap();
        let allowed = vec![PathBuf::from("/tmp")];
        let result = resolve_path_sandboxed(workspace.path(), "/tmp/test_file.txt", &allowed);
        assert!(
            result.is_ok(),
            "resolve_path_sandboxed must allow /tmp when in allowed_paths: {:?}",
            result
        );
        let resolved = result.unwrap();
        assert!(
            resolved.starts_with(Path::new("/tmp").canonicalize().unwrap()),
            "resolved temp path must stay within the configured temp root: {:?}",
            resolved
        );
    }

    /// Regression: a workspace under $TMPDIR (e.g. /tmp/.../tmpXXX) plus a
    /// relative input that climbs out via `..` MUST NOT be rescued by the
    /// allowlist. Relative paths express intent "stay inside workspace";
    /// the /tmp allowlist is for absolute paths the user explicitly named.
    /// Conflating the two lets `read_file("../../foo")` from a workspace
    /// inside /tmp escape the sandbox.
    #[test]
    fn resolve_path_relative_dot_dot_escape_is_denied_even_when_landing_in_tmp() {
        let tmp_root = std::env::temp_dir();
        let workspace = tempfile::tempdir_in(&tmp_root).unwrap();
        // Climb above the workspace, land in /tmp (which is in default
        // allowed_paths). Must still be denied because the request was
        // a relative path that resolved out of workspace_root.
        let result = resolve_path(workspace.path(), "../escape.txt");
        assert!(
            result.is_err(),
            "relative ../ that escapes workspace must be denied even when result is under /tmp: {:?}",
            result
        );
        assert!(result.unwrap_err().contains("SANDBOX_DENIED"));
    }

    #[test]
    fn resolve_path_sandboxed_still_denies_etc() {
        let workspace = tempfile::tempdir().unwrap();
        let allowed = vec![PathBuf::from("/tmp")];
        let result = resolve_path_sandboxed(workspace.path(), "/etc/passwd", &allowed);
        assert!(
            result.is_err(),
            "/etc must still be denied even with /tmp allowed"
        );
    }

    #[test]
    fn resolve_path_sandboxed_allows_workspace_paths() {
        let workspace = tempfile::tempdir().unwrap();
        std::fs::write(workspace.path().join("hello.txt"), "hi").unwrap();
        let allowed = vec![PathBuf::from("/tmp")];
        let result = resolve_path_sandboxed(workspace.path(), "hello.txt", &allowed);
        assert!(result.is_ok(), "workspace-relative paths must still work");
    }

    // ── normalize_line_endings_to_lf ─────────────────────────────

    #[test]
    fn normalize_crlf_to_lf_preserves_line_count() {
        let s = "a\r\nb\r\nc";
        assert_eq!(normalize_line_endings_to_lf(s), "a\nb\nc");
    }

    #[test]
    fn normalize_lone_cr_becomes_lf() {
        // Classic Mac line endings — rare but the conversion must
        // still produce valid Unix text, not silent corruption.
        let s = "a\rb\rc";
        assert_eq!(normalize_line_endings_to_lf(s), "a\nb\nc");
    }

    #[test]
    fn normalize_lf_only_is_idempotent_and_allocation_free() {
        // Fast path: no `\r` anywhere → function returns identical
        // content. The caller's fast path relies on this.
        let s = "a\nb\nc";
        assert_eq!(normalize_line_endings_to_lf(s), "a\nb\nc");
    }

    #[test]
    fn normalize_mixed_crlf_and_lf_is_uniform() {
        let s = "a\r\nb\nc\r\nd";
        assert_eq!(normalize_line_endings_to_lf(s), "a\nb\nc\nd");
    }

    // ── normalize_content_before_write: CRLF + trailing newline ──

    #[test]
    fn write_file_crlf_input_gets_normalized_to_lf_before_newline_check() {
        // Regression guard: previously a file with `\r\n` endings
        // would pass `ends_with('\n')` (it literally did) and the
        // "already has newline" branch kicked in, leaving the file
        // on disk with mixed endings.
        let tmp = TempDir::new().unwrap();
        let content_crlf = "one\r\ntwo\r\nthree";
        let args = serde_json::json!({
            "path": "notes.txt",
            "content": content_crlf,
        });
        let result = write_file(tmp.path(), &args);
        assert!(!result.is_error, "write should succeed: {}", result.output);
        let written = std::fs::read_to_string(tmp.path().join("notes.txt")).unwrap();
        assert!(
            !written.contains('\r'),
            "file must not contain \\r: {written:?}"
        );
        assert!(written.ends_with('\n'), "file must end with LF");
    }

    // ── should_ensure_trailing_newline: basename fallback ────────

    #[test]
    fn extensionless_text_basenames_enforce_newline() {
        for name in ["Makefile", "Dockerfile", "Rakefile", "README", "LICENSE"] {
            let tmp = TempDir::new().unwrap();
            let args = serde_json::json!({
                "path": name,
                "content": "body-without-newline",
            });
            let result = write_file(tmp.path(), &args);
            assert!(
                !result.is_error,
                "write of {name} failed: {}",
                result.output
            );
            let written = std::fs::read_to_string(tmp.path().join(name)).unwrap();
            assert!(
                written.ends_with('\n'),
                "{name} must gain trailing newline (extensionless text); got {written:?}"
            );
        }
    }

    #[test]
    fn dotfile_text_basenames_enforce_newline() {
        for name in [".gitignore", ".editorconfig", ".bashrc"] {
            let tmp = TempDir::new().unwrap();
            let args = serde_json::json!({
                "path": name,
                "content": "*.log",
            });
            let result = write_file(tmp.path(), &args);
            assert!(!result.is_error, "{name}: {}", result.output);
            let written = std::fs::read_to_string(tmp.path().join(name)).unwrap();
            assert!(written.ends_with('\n'), "{name} must gain trailing newline");
        }
    }

    #[test]
    fn unknown_extension_does_not_force_newline() {
        // Conservative: unknown extension → leave content alone. We
        // don't want to mangle binary files we haven't classified.
        let tmp = TempDir::new().unwrap();
        let args = serde_json::json!({
            "path": "data.unknownext",
            "content": "raw-bytes",
        });
        let result = write_file(tmp.path(), &args);
        assert!(!result.is_error);
        let written = std::fs::read_to_string(tmp.path().join("data.unknownext")).unwrap();
        assert!(
            !written.ends_with('\n'),
            "unknown extension must not gain a synthetic newline; got {written:?}"
        );
    }

    // ── comment_line_count: narrowed to doc-comments ─────────────

    #[test]
    fn comment_line_count_narrowed_ignores_shebang() {
        // Regression: the old `#`-prefix rule treated the shebang
        // as a comment, so any edit that dropped the shebang was
        // rejected as "comment loss" even when intentional (e.g.
        // converting a script into a module).
        let with_shebang = "#!/usr/bin/env python\n# coding: utf-8\nx = 1\n";
        let without_shebang = "x = 1\n";
        assert_eq!(
            comment_line_count(with_shebang),
            comment_line_count(without_shebang),
            "shebang + coding pragma must not inflate the doc-comment count"
        );
    }

    #[test]
    fn comment_line_count_counts_rust_doc_comments() {
        let s = "/// Doc1\n/// Doc2\n//! Module doc\nfn plain_code() {}\n// regular comment\n";
        // Only the 3 rust doc lines count; the `//` is not a doc comment.
        assert_eq!(comment_line_count(s), 3);
    }

    #[test]
    fn comment_line_count_counts_jsdoc_opener() {
        let s = "/**\n * Hello\n */\nfunction f() {}\n";
        assert_eq!(comment_line_count(s), 3);
    }

    #[test]
    fn str_replace_rejects_jsdoc_continuation_line_loss_by_default() {
        let tmp = TempDir::new().unwrap();
        let original = "/**\n * Important details\n */\nfunction thing() {}\n";
        std::fs::write(tmp.path().join("doc.js"), original).unwrap();
        let args = serde_json::json!({
            "path": "doc.js",
            "old_str": original,
            "new_str": "/**\n */\nfunction thing() {}\n"
        });

        let result = str_replace(tmp.path(), &args);

        assert!(
            result.is_error,
            "JSDoc continuation line loss should be rejected: {}",
            result.output
        );
        assert!(
            result.output.contains("comment/doc-comment"),
            "got: {}",
            result.output
        );
        let content = std::fs::read_to_string(tmp.path().join("doc.js")).unwrap();
        assert_eq!(content, original);
    }

    // ── Atomic write pipeline ────────────────────────────────────

    #[test]
    fn atomic_write_staging_path_is_sibling_not_target() {
        let root = TempDir::new().unwrap();
        let target = root.path().join("lib.rs");
        let staging = stage_file(&target, b"candidate\n").unwrap();
        assert_eq!(
            staging.path().parent(),
            target.parent(),
            "staging tmp must live beside the target, not in /tmp"
        );
        // And must not equal the target.
        assert_ne!(staging.path().file_name(), target.file_name());
        let second = stage_file(&target, b"other\n").unwrap();
        assert_ne!(staging.path(), second.path());
        assert_eq!(std::fs::read(staging.path()).unwrap(), b"candidate\n");
    }

    #[test]
    fn atomic_write_revalidates_after_staging_and_cleans_up_on_conflict() {
        let root = TempDir::new().unwrap();
        let target = root.path().join("file.txt");
        std::fs::write(&target, "original\n").unwrap();
        let hash = content_hash("original\n");
        let staged = stage_file(&target, b"candidate\n").unwrap();
        let staging_path = staged.path().to_path_buf();
        std::fs::write(&target, "external\n").unwrap();
        assert!(publish_staged_file(staged, &target, Some(&hash)).is_err());
        assert_eq!(std::fs::read(&target).unwrap(), b"external\n");
        assert!(!staging_path.exists());
    }

    #[test]
    fn prepared_write_rejects_new_target_race_and_non_file_preimage() {
        let root = TempDir::new().unwrap();
        let prepared = prepare_write_file(
            root.path(),
            &serde_json::json!({"path":"file.txt", "content":"candidate"}),
        )
        .unwrap();
        std::fs::write(prepared.path(), "external").unwrap();
        assert!(prepared.apply().is_error);
        assert_eq!(std::fs::read(prepared.path()).unwrap(), b"external");
        std::fs::create_dir(root.path().join("directory")).unwrap();
        assert!(
            prepare_write_file(
                root.path(),
                &serde_json::json!({"path":"directory", "content":"candidate"}),
            )
            .is_err()
        );
    }

    #[test]
    fn atomic_write_completes_cleanly_with_no_stale_tmp() {
        // After a successful atomic write, the staging tmp must be
        // renamed (not left behind) and the target must have the
        // final content.
        let tmp = TempDir::new().unwrap();
        let target = tmp.path().join("lib.rs");
        std::fs::write(&target, "original\n").unwrap();

        let hash = content_hash("original\n");
        write_file_atomic(&target, b"pub fn new_body() {}\n", Some(&hash)).unwrap();
        assert_eq!(
            std::fs::read_to_string(&target).unwrap(),
            "pub fn new_body() {}\n",
            "target must have the new content after atomic write"
        );
        // Directory must contain exactly `lib.rs` — no lingering
        // `.astra-tmp.*` staging file after the rename.
        let leftover: Vec<_> = std::fs::read_dir(tmp.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.contains(".astra-tmp."))
            .collect();
        assert!(
            leftover.is_empty(),
            "no staging tmp files should remain; got {leftover:?}"
        );
    }

    #[test]
    fn atomic_write_target_contains_new_content_after_success() {
        // End-to-end: write, check content lands.
        let tmp = TempDir::new().unwrap();
        let target = tmp.path().join("hello.txt");
        let result = write_file_atomic(&target, b"hello world\n", None);
        assert!(result.is_ok(), "atomic write must succeed: {result:?}");
        assert_eq!(std::fs::read_to_string(&target).unwrap(), "hello world\n");
    }

    #[cfg(unix)]
    #[test]
    fn prepared_write_preserves_existing_executable_permissions() {
        use std::os::unix::fs::PermissionsExt;
        let root = TempDir::new().unwrap();
        let target = root.path().join("script.sh");
        std::fs::write(&target, "#!/bin/sh\necho old\n").unwrap();
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o750)).unwrap();
        let result = write_file(
            root.path(),
            &serde_json::json!({
                "path":"script.sh", "content":"#!/bin/sh\necho new\n"
            }),
        );
        assert!(!result.is_error, "{}", result.output);
        assert_eq!(
            std::fs::metadata(&target).unwrap().permissions().mode() & 0o777,
            0o750
        );
        assert_eq!(
            std::fs::read_to_string(&target).unwrap(),
            "#!/bin/sh\necho new\n"
        );
    }

    #[test]
    fn atomic_write_target_preserved_on_staging_failure() {
        // If the staging write fails (e.g. the parent dir is not
        // writable), the existing target must NOT be touched. Guard
        // against the old behaviour where a partial `fs::write`
        // could truncate the target before erroring.
        let tmp = TempDir::new().unwrap();
        let target = tmp.path().join("existing.txt");
        std::fs::write(&target, "ORIGINAL\n").unwrap();

        // Force staging failure by making the parent directory
        // read-only on Unix.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let orig_perm = std::fs::metadata(tmp.path()).unwrap().permissions();
            let mut ro = orig_perm.clone();
            ro.set_mode(0o500); // r-x only, no write for owner
            std::fs::set_permissions(tmp.path(), ro).unwrap();

            let hash = content_hash("ORIGINAL\n");
            let result = write_file_atomic(&target, b"NEW\n", Some(&hash));

            // Restore perms before asserting so tempdir drop works.
            std::fs::set_permissions(tmp.path(), orig_perm).unwrap();

            assert!(result.is_err(), "staging write should have failed");
            assert_eq!(
                std::fs::read_to_string(&target).unwrap(),
                "ORIGINAL\n",
                "target must remain untouched when staging fails"
            );
        }
    }

    #[test]
    fn str_replace_allows_shebang_removal() {
        // Concrete end-to-end regression: before the narrowing,
        // dropping a shebang raised "removes comment/doc-comment
        // lines". After the fix, the edit should proceed — shebangs
        // aren't doc comments.
        let tmp = TempDir::new().unwrap();
        let original = "#!/usr/bin/env python3\nprint('hi')\n";
        std::fs::write(tmp.path().join("run.py"), original).unwrap();
        let args = serde_json::json!({
            "path": "run.py",
            "old_str": original,
            "new_str": "print('hi')\n",
        });
        let result = str_replace(tmp.path(), &args);
        assert!(
            !result.is_error,
            "shebang removal should succeed (not a doc comment): {}",
            result.output
        );
    }
}
