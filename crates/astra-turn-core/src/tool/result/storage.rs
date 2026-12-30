//! Disk persistence for large tool results.
//!
//! Runtime persistence writes immutable, run-bound tool documents and returns
//! a compact preview with a typed artifact handle. The journal descriptor
//! preserves the exact result identity for verified recovery and paging.
//!
//! The model-facing reference is a logical session artifact handle, not a
//! physical path. Paths contain runtime-specific user scopes and are easy for
//! the model to copy incorrectly; callers that need the full body must resolve
//! the handle through runtime-owned artifact APIs.

use std::{
    io::{self, Read},
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

use astra_services::session_artifact_store::SESSION_TOOL_RESULT_ARTIFACT_URI_PREFIX;
use astra_services::session_journal::{
    TaskOutputOmission, ToolResultArtifactDescriptor, ToolResultDocumentKind,
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::orchestration::agent_result_wire::AgentToolResultStatusKind;

/// Maximum length of the human-readable portion of a sanitized filename.
/// Full filename has an 8-char hex hash suffix to prevent collisions when
/// different `tool_call_id`s sanitize to the same string.
const SAFE_ID_MAX_READABLE: usize = 64;

/// Sanitize a tool_call_id into a filesystem-safe filename stem.
///
/// Replaces every non-`[A-Za-z0-9_-]` character with `_`, truncates the
/// readable portion, and appends an 8-char hex hash of the original id to
/// prevent collisions (e.g. `a/b` and `a_b` would otherwise both map to `a_b`).
fn safe_filename_stem(tool_call_id: &str) -> String {
    let mut readable: String = tool_call_id
        .chars()
        .map(|c| {
            if c.is_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if readable.chars().count() > SAFE_ID_MAX_READABLE {
        readable = readable.chars().take(SAFE_ID_MAX_READABLE).collect();
    }
    // FNV-1a 64-bit: stable and deterministic across processes/Rust versions,
    // unlike std::collections::hash_map::DefaultHasher which has no stability guarantees.
    let suffix = fnv1a_64(tool_call_id.as_bytes());
    format!("{readable}-{suffix:016x}")
}

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

/// Maximum new tool-result artifact body, including any storage envelope.
pub const TOOL_RESULT_ARTIFACT_MAX_BYTES: usize = 16 * 1024 * 1024;

/// Number of chars to include as a preview in the replacement message.
///
/// Reserve space in the generic inline budget for the recovery envelope.
/// The canonical serialized-byte budget remains authoritative for escaped or
/// multibyte content and unusually long identities.
pub const TOOL_RESULT_PREVIEW_CHARS: usize =
    astra_core::runtime_limits::DEFAULT_TOOL_RESULT_INLINE_CHARS.saturating_sub(1_024);

/// XML-style tag that wraps the persisted-output reference.
const PERSISTED_TAG_OPEN: &str = "<persisted-output>";
const PERSISTED_TAG_CLOSE: &str = "</persisted-output>";

/// Immutable, journal-addressed results are partitioned by run. A provider
/// call id is unique only within a run, so physical authority includes both
/// identities.
const RUN_SCOPED_RESULTS_SUBDIR: &str = "runs";
const ARTIFACT_MANIFESTS_SUBDIR: &str = "manifests";
/// Descriptor metadata has a separate bound from the pageable result payload.
const MAX_ARTIFACT_MANIFEST_BYTES: usize = 64 * 1024;

static NEXT_IMMUTABLE_TEMP_ID: AtomicU64 = AtomicU64::new(0);

/// Internal canonical-history field carrying the immutable run owner of a
/// tool-result message.  It is retained in runtime history so later
/// compaction can address the same run-bound artifact; provider projection
/// removes it before serialization.
pub const TOOL_RESULT_RUN_ID_FIELD: &str = "_astra_tool_result_run_id";

/// Internal canonical-history field carrying the immutable descriptor for a
/// result that has already been moved out of the prompt.  Compression layers
/// use this typed marker instead of classifying the rendered body.
pub const TOOL_RESULT_ARTIFACT_DESCRIPTOR_FIELD: &str = "_astra_tool_result_artifact";

pub const TOOL_RESULT_TOOL_NAME_FIELD: &str = "_tool_name";

/// A UTF-8-safe byte window over one persisted tool result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersistedToolResultWindow {
    pub content: String,
    pub offset: usize,
    pub next_offset: usize,
    pub total_bytes: usize,
}

impl PersistedToolResultWindow {
    #[must_use]
    pub fn is_complete(&self) -> bool {
        self.next_offset >= self.total_bytes
    }
}

/// Persisted model projection plus the journal-only authority for its full
/// bytes. The replacement is intentionally unchanged from the ordinary
/// provider-facing representation; only the typed journal record carries the
/// descriptor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersistedToolResult {
    pub replacement: String,
    /// Byte range of the rendered sample, excluding the rotating recovery envelope.
    pub preview_range: Option<std::ops::Range<usize>>,
    pub descriptor: astra_services::session_journal::ToolResultArtifactDescriptor,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ToolResultRunIdentityError {
    #[error("tool-result run identity must be non-empty")]
    Empty,
    #[error("tool-result run identity is not a valid durable identifier")]
    Invalid,
    #[error("tool-result message already contains invalid run identity metadata")]
    ExistingInvalid,
    #[error(
        "tool-result run identity cannot be replaced once assigned (existing '{existing}', requested '{requested}')"
    )]
    Conflict { existing: String, requested: String },
    #[error("tool-result message must be an object")]
    NotAnObject,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ToolResultArtifactMetadataError {
    #[error("tool-result message must be an object")]
    NotAnObject,
    #[error("tool-result artifact descriptor is invalid")]
    InvalidDescriptor,
    #[error("tool-result artifact descriptor cannot be replaced once assigned")]
    Conflict,
    #[error("tool-result artifact descriptor identity does not match its message")]
    IdentityMismatch,
}

/// Return the run identity attached to a canonical tool-result message.
///
/// A current loop run is not a sufficient substitute: history may contain
/// results from multiple runs, and assigning the current id would make a
/// replayed call appear to own another run's evidence.  Callers therefore
/// must use this per-message identity and fail closed when it is absent.
#[must_use]
pub fn tool_result_run_id(message: &Value) -> Option<&str> {
    message
        .get(TOOL_RESULT_RUN_ID_FIELD)
        .and_then(Value::as_str)
        .filter(|run_id| is_valid_tool_result_run_id(run_id))
}

/// The run identity is durable protocol metadata, not arbitrary model text.
/// Keep its validation aligned with the service identity boundary so invalid
/// values cannot become either artifact owners or sanitizer exemptions.
#[must_use]
pub fn is_valid_tool_result_run_id(run_id: &str) -> bool {
    !run_id.is_empty()
        && run_id.len() <= 64
        && run_id.trim() == run_id
        && !run_id.chars().any(char::is_control)
}

/// Attach the immutable run owner to a canonical tool-result message.
/// Empty identities are deliberately ignored instead of creating a handle
/// that cannot be verified during resume or introspection.
pub fn mark_tool_result_run_id(
    message: &mut Value,
    run_id: Option<&str>,
) -> Result<(), ToolResultRunIdentityError> {
    let Some(run_id) = run_id else {
        return Ok(());
    };
    if run_id.trim().is_empty() {
        return Err(ToolResultRunIdentityError::Empty);
    }
    if !is_valid_tool_result_run_id(run_id) {
        return Err(ToolResultRunIdentityError::Invalid);
    }
    let Some(object) = message.as_object_mut() else {
        return Err(ToolResultRunIdentityError::NotAnObject);
    };
    if let Some(existing) = object.get(TOOL_RESULT_RUN_ID_FIELD) {
        let Some(existing) = existing.as_str() else {
            return Err(ToolResultRunIdentityError::ExistingInvalid);
        };
        if !is_valid_tool_result_run_id(existing) {
            return Err(ToolResultRunIdentityError::ExistingInvalid);
        }
        if existing == run_id {
            return Ok(());
        }
        return Err(ToolResultRunIdentityError::Conflict {
            existing: existing.to_string(),
            requested: run_id.to_string(),
        });
    }
    object.insert(
        TOOL_RESULT_RUN_ID_FIELD.to_string(),
        Value::String(run_id.to_string()),
    );
    Ok(())
}

/// Read the typed descriptor carried by a canonical tool-result message.
#[must_use]
pub fn tool_result_artifact_descriptor(
    message: &Value,
) -> Option<astra_services::session_journal::ToolResultArtifactDescriptor> {
    let descriptor = message
        .get(TOOL_RESULT_ARTIFACT_DESCRIPTOR_FIELD)
        .and_then(parse_tool_result_artifact_descriptor)?;
    let call_id = message.get("tool_call_id").and_then(Value::as_str);
    let run_id = message
        .get(TOOL_RESULT_RUN_ID_FIELD)
        .and_then(Value::as_str);
    artifact_descriptor_matches_identity(&descriptor, call_id, run_id).then_some(descriptor)
}

/// Check that an artifact descriptor is bound to the message identity that
/// carries it. Descriptor shape alone is not authority: a valid handle from
/// another call or run must never make a tool result look recoverable.
#[must_use]
pub fn artifact_descriptor_matches_identity(
    descriptor: &astra_services::session_journal::ToolResultArtifactDescriptor,
    call_id: Option<&str>,
    run_id: Option<&str>,
) -> bool {
    descriptor.document_kind.is_result()
        && call_id == Some(descriptor.call_id.as_str())
        && run_id == Some(descriptor.run_id.as_str())
}

/// Parse and validate one descriptor value carried in canonical message
/// metadata. Consumers inspect the typed identity without reserializing
/// the complete canonical message.
#[must_use]
pub fn parse_tool_result_artifact_descriptor(
    value: &Value,
) -> Option<astra_services::session_journal::ToolResultArtifactDescriptor> {
    let descriptor: astra_services::session_journal::ToolResultArtifactDescriptor =
        serde_json::from_value(value.clone()).ok()?;
    (descriptor.document_kind.is_result() && valid_artifact_descriptor(&descriptor))
        .then_some(descriptor)
}

/// Attach a validated immutable artifact descriptor to a canonical message.
/// Replaying the same message is idempotent; a different descriptor cannot
/// replace the existing owner/evidence binding.
pub fn mark_tool_result_artifact_descriptor(
    message: &mut Value,
    descriptor: Option<&astra_services::session_journal::ToolResultArtifactDescriptor>,
) -> Result<(), ToolResultArtifactMetadataError> {
    let Some(descriptor) = descriptor else {
        return Ok(());
    };
    if !valid_artifact_descriptor(descriptor) {
        return Err(ToolResultArtifactMetadataError::InvalidDescriptor);
    }
    let Some(object) = message.as_object_mut() else {
        return Err(ToolResultArtifactMetadataError::NotAnObject);
    };
    let call_id = object.get("tool_call_id").and_then(Value::as_str);
    let run_id = object.get(TOOL_RESULT_RUN_ID_FIELD).and_then(Value::as_str);
    if !artifact_descriptor_matches_identity(descriptor, call_id, run_id) {
        return Err(ToolResultArtifactMetadataError::IdentityMismatch);
    }
    if let Some(existing) = object.get(TOOL_RESULT_ARTIFACT_DESCRIPTOR_FIELD) {
        let existing = serde_json::from_value::<
            astra_services::session_journal::ToolResultArtifactDescriptor,
        >(existing.clone())
        .ok();
        if existing.as_ref() == Some(descriptor) {
            return Ok(());
        }
        return Err(ToolResultArtifactMetadataError::Conflict);
    }
    object.insert(
        TOOL_RESULT_ARTIFACT_DESCRIPTOR_FIELD.to_string(),
        serde_json::to_value(descriptor)
            .map_err(|_| ToolResultArtifactMetadataError::InvalidDescriptor)?,
    );
    Ok(())
}

/// Failure to establish the durable identity of a tool-result artifact.
///
/// An identity conflict is a protocol violation: replaying the same run/call
/// may observe the same bytes, but it may never replace them with different
/// bytes. Ordinary filesystem failures remain separately observable so the
/// caller does not have to infer either condition from display text.
#[derive(Debug, thiserror::Error)]
pub enum ToolResultPersistenceError {
    #[error("tool document is {actual_bytes} bytes, above the {max_bytes} byte artifact limit")]
    TooLarge {
        actual_bytes: usize,
        max_bytes: usize,
    },
    #[error(
        "tool-document {document_kind:?} identity conflict for run '{run_id}' and call '{call_id}'"
    )]
    IdentityConflict {
        run_id: String,
        call_id: String,
        document_kind: astra_services::session_journal::ToolResultDocumentKind,
    },
    #[error("tool-result persistence failed: {0}")]
    Io(#[source] io::Error),
}

pub fn check_tool_document_size(actual_bytes: usize) -> Result<(), ToolResultPersistenceError> {
    if actual_bytes > TOOL_RESULT_ARTIFACT_MAX_BYTES {
        return Err(ToolResultPersistenceError::TooLarge {
            actual_bytes,
            max_bytes: TOOL_RESULT_ARTIFACT_MAX_BYTES,
        });
    }
    Ok(())
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RunBoundArtifactHandle {
    #[serde(
        default,
        skip_serializing_if = "astra_services::session_journal::ToolResultDocumentKind::is_result"
    )]
    kind: astra_services::session_journal::ToolResultDocumentKind,
    v: u32,
    run: String,
    call: String,
    len: u64,
    sha256: String,
}

enum ArtifactReference {
    Inline(astra_services::session_journal::ToolResultArtifactDescriptor),
    Stored {
        kind: astra_services::session_journal::ToolResultDocumentKind,
        digest: String,
    },
}

impl ArtifactReference {
    fn is_result(&self) -> bool {
        match self {
            Self::Inline(descriptor) => descriptor.document_kind.is_result(),
            Self::Stored { kind, .. } => kind.is_result(),
        }
    }
}

/// FNV-1a 64-bit hash — stable and deterministic across processes and Rust versions.
fn fnv1a_64(data: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in data {
        hash ^= b as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

/// Persist a result and return its typed, run-bound journal authority.
///
/// This metadata is internal C2 evidence. It is not embedded into the
/// model-facing display envelope, so provider prompt/schema/cache structure
/// remains unchanged.
pub fn persist_tool_result_with_descriptor(
    session_dir: &Path,
    run_id: &str,
    tool_call_id: &str,
    tool_name: &str,
    content: &str,
) -> Result<PersistedToolResult, ToolResultPersistenceError> {
    persist_tool_document_with_descriptor(
        session_dir,
        run_id,
        tool_call_id,
        tool_name,
        content,
        astra_services::session_journal::ToolResultDocumentKind::Result,
        None,
    )
}

/// Persist a separately identified document of the same invocation. It uses
/// the existing immutable artifact store and recovery protocol. A supplied
/// model preview must already be sanitized and bounded by its caller.
pub fn persist_tool_document_with_descriptor(
    session_dir: &Path,
    run_id: &str,
    tool_call_id: &str,
    tool_name: &str,
    content: &str,
    document_kind: astra_services::session_journal::ToolResultDocumentKind,
    model_preview: Option<&str>,
) -> Result<PersistedToolResult, ToolResultPersistenceError> {
    let descriptor = document_descriptor(run_id, tool_call_id, content, document_kind)?;
    persist_document(session_dir, descriptor, tool_name, content, model_preview)
}

/// Request-only projection. A descriptor may describe a different (e.g. already
/// abbreviated) body. Never publish those bytes under the original identity.
pub fn project_tool_result_for_request(
    session_dir: &Path,
    message: &Value,
    tool_name: &str,
    preview_chars: usize,
) -> Option<PersistedToolResult> {
    let content = message.get("content")?.as_str()?;
    let descriptor = if message.get(TOOL_RESULT_ARTIFACT_DESCRIPTOR_FIELD).is_some() {
        let descriptor = tool_result_artifact_descriptor(message)?;
        check_tool_document_size(content.len()).ok()?;
        if descriptor.byte_len != content.len() as u64
            || descriptor.content_sha256 != format!("{:x}", Sha256::digest(content.as_bytes()))
        {
            return None;
        }
        descriptor
    } else {
        document_descriptor(
            tool_result_run_id(message)?,
            message.get("tool_call_id")?.as_str()?,
            content,
            ToolResultDocumentKind::Result,
        )
        .ok()?
    };
    let preview = if tool_name == "agent"
        && let Some(receipt) = AgentPreview::parse(content)
    {
        // Keep the original message if the selected scope cannot fit.
        receipt.render(preview_chars)?
    } else {
        astra_text_utils::credential_redaction::truncate_redacted_head_tail_chars(
            content,
            preview_chars,
        )
    };
    persist_document(session_dir, descriptor, tool_name, content, Some(&preview)).ok()
}

fn persist_document(
    session_dir: &Path,
    descriptor: ToolResultArtifactDescriptor,
    tool_name: &str,
    content: &str,
    model_preview: Option<&str>,
) -> Result<PersistedToolResult, ToolResultPersistenceError> {
    publish_document(session_dir, &descriptor, content)?;
    let artifact_uri = session_tool_result_artifact_uri_for_descriptor(&descriptor);
    let (replacement, preview_range) = build_replacement(
        &descriptor.call_id,
        tool_name,
        content,
        &artifact_uri,
        model_preview,
    );
    Ok(PersistedToolResult {
        replacement,
        preview_range: Some(preview_range),
        descriptor,
    })
}

/// Persist a result for history compaction and return a deliberately small
/// recovery projection.
///
/// The ordinary model projection includes a preview and several lines of
/// navigation guidance because it is the first presentation of a large tool
/// result.  A microcompacted result has already been shown to the model, so
/// replaying that envelope would spend more prompt/cache bytes than the
/// bounded result itself.  The compact projection keeps only the typed,
/// run-bound handle and the canonical introspection operation.
pub fn persist_tool_result_for_compaction(
    session_dir: &Path,
    run_id: &str,
    tool_call_id: &str,
    tool_name: &str,
    content: &str,
) -> Result<PersistedToolResult, ToolResultPersistenceError> {
    let prepared = prepare_tool_result_for_compaction(run_id, tool_call_id, tool_name, content)?;
    publish_document(session_dir, &prepared.descriptor, content)?;
    Ok(prepared)
}

/// Prepare the exact compact recovery projection without touching disk.
/// Callers can reject a candidate that would not reduce bytes/tokens before
/// establishing an immutable artifact, avoiding orphan files for tiny tool
/// results.
pub fn prepare_tool_result_for_compaction(
    run_id: &str,
    tool_call_id: &str,
    tool_name: &str,
    content: &str,
) -> Result<PersistedToolResult, ToolResultPersistenceError> {
    let descriptor = document_descriptor(
        run_id,
        tool_call_id,
        content,
        ToolResultDocumentKind::Result,
    )?;
    let artifact_uri = session_tool_result_artifact_uri_for_descriptor(&descriptor);
    Ok(PersistedToolResult {
        preview_range: None,
        replacement: build_compact_replacement(tool_call_id, tool_name, &artifact_uri),
        descriptor,
    })
}

fn document_descriptor(
    run_id: &str,
    tool_call_id: &str,
    content: &str,
    document_kind: ToolResultDocumentKind,
) -> Result<ToolResultArtifactDescriptor, ToolResultPersistenceError> {
    check_tool_document_size(content.len())?;
    if !is_valid_tool_result_run_id(run_id) || tool_call_id.trim().is_empty() {
        return Err(ToolResultPersistenceError::Io(io::Error::new(
            io::ErrorKind::InvalidInput,
            "run_id and tool_call_id must be valid non-empty identifiers",
        )));
    }
    Ok(ToolResultArtifactDescriptor {
        document_kind,
        version: astra_services::session_journal::TOOL_RESULT_ARTIFACT_DESCRIPTOR_VERSION,
        call_id: tool_call_id.to_string(),
        run_id: run_id.to_string(),
        byte_len: content.len() as u64,
        content_sha256: format!("{:x}", Sha256::digest(content.as_bytes())),
    })
}

fn publish_document(
    session_dir: &Path,
    descriptor: &ToolResultArtifactDescriptor,
    content: &str,
) -> Result<(), ToolResultPersistenceError> {
    let (manifest, digest) = encoded_artifact_manifest(descriptor);
    if manifest.len() > MAX_ARTIFACT_MANIFEST_BYTES {
        return Err(ToolResultPersistenceError::Io(io::Error::new(
            io::ErrorKind::InvalidInput,
            "tool-result manifest exceeds the descriptor size limit",
        )));
    }
    let path = run_scoped_document_path(
        session_dir,
        &descriptor.run_id,
        &descriptor.call_id,
        descriptor.document_kind,
    );
    write_immutable_result(&path, content.as_bytes())
        .and_then(|()| {
            write_immutable_result(&artifact_manifest_path(session_dir, &digest), &manifest)
        })
        .map_err(|error| match error {
            ImmutableWriteError::IdentityConflict => ToolResultPersistenceError::IdentityConflict {
                run_id: descriptor.run_id.clone(),
                call_id: descriptor.call_id.clone(),
                document_kind: descriptor.document_kind,
            },
            ImmutableWriteError::Io(error) => ToolResultPersistenceError::Io(error),
        })
}

fn run_scoped_result_path(session_dir: &Path, run_id: &str, tool_call_id: &str) -> PathBuf {
    run_scoped_document_path(
        session_dir,
        run_id,
        tool_call_id,
        astra_services::session_journal::ToolResultDocumentKind::Result,
    )
}

fn run_scoped_document_path(
    session_dir: &Path,
    run_id: &str,
    tool_call_id: &str,
    kind: astra_services::session_journal::ToolResultDocumentKind,
) -> PathBuf {
    let run_dir = session_dir
        .join(astra_services::session_artifact_store::LOCAL_SESSION_TOOL_RESULTS_DIR)
        .join(RUN_SCOPED_RESULTS_SUBDIR)
        .join(safe_filename_stem(run_id));
    let dir = match kind {
        astra_services::session_journal::ToolResultDocumentKind::Result => run_dir,
        astra_services::session_journal::ToolResultDocumentKind::RuntimeGuidance => {
            run_dir.join("runtime-guidance")
        }
    };
    dir.join(format!("{}.txt", safe_filename_stem(tool_call_id)))
}

/// Establish one immutable physical identity. A same-run/same-call replay may
/// observe the exact same bytes; different bytes are an identity conflict and
/// fail closed rather than overwriting already-journaled evidence.
#[derive(Debug)]
enum ImmutableWriteError {
    IdentityConflict,
    Io(io::Error),
}

fn write_immutable_result(path: &Path, content: &[u8]) -> Result<(), ImmutableWriteError> {
    write_immutable_result_with(path, content, |file, bytes| {
        std::io::Write::write_all(file, bytes)
    })
}

fn write_immutable_result_with(
    path: &Path,
    content: &[u8],
    write_content: impl FnOnce(&mut std::fs::File, &[u8]) -> io::Result<()>,
) -> Result<(), ImmutableWriteError> {
    let parent = path.parent().ok_or_else(|| {
        ImmutableWriteError::Io(io::Error::new(
            io::ErrorKind::InvalidInput,
            "run-scoped result path has no parent",
        ))
    })?;
    // A concurrent publisher (or a failed directory sync) may have left a
    // complete, file-synced link without a durable directory entry. Replay
    // cannot skip the directory barrier, but needs no temp write/file fsync.
    match verify_immutable_replay(path, content) {
        Ok(()) => {
            return std::fs::File::open(parent)
                .and_then(|directory| directory.sync_all())
                .map_err(ImmutableWriteError::Io);
        }
        Err(ImmutableWriteError::Io(error)) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    std::fs::create_dir_all(parent).map_err(ImmutableWriteError::Io)?;
    let file_name = path.file_name().ok_or_else(|| {
        ImmutableWriteError::Io(io::Error::new(
            io::ErrorKind::InvalidInput,
            "run-scoped result path has no filename",
        ))
    })?;
    let temp_id = NEXT_IMMUTABLE_TEMP_ID.fetch_add(1, Ordering::Relaxed);
    let temp_path = parent.join(format!(
        ".{}.{}.{}.tmp",
        file_name.to_string_lossy(),
        std::process::id(),
        temp_id
    ));
    let mut temp_file = std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&temp_path)
        .map_err(ImmutableWriteError::Io)?;
    if let Err(error) = write_content(&mut temp_file, content).and_then(|()| temp_file.sync_all()) {
        drop(temp_file);
        let _ = std::fs::remove_file(&temp_path);
        return Err(ImmutableWriteError::Io(error));
    }
    drop(temp_file);

    let published = match std::fs::hard_link(&temp_path, path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            verify_immutable_replay(path, content)
        }
        Err(error) => Err(ImmutableWriteError::Io(error)),
    };
    if let Err(error) = published {
        // A failed publish must not leave unbounded orphaned temporary files
        // under a long-lived session.  Best-effort cleanup is deliberately
        // separate from the authoritative publish error.
        let _ = std::fs::remove_file(&temp_path);
        let _ = std::fs::File::open(parent).and_then(|directory| directory.sync_all());
        return Err(error);
    }
    let cleanup = std::fs::remove_file(&temp_path);
    let sync = std::fs::File::open(parent).and_then(|directory| directory.sync_all());
    cleanup.map_err(ImmutableWriteError::Io)?;
    sync.map_err(ImmutableWriteError::Io)
}

fn verify_immutable_replay(path: &Path, content: &[u8]) -> Result<(), ImmutableWriteError> {
    let metadata = std::fs::symlink_metadata(path).map_err(ImmutableWriteError::Io)?;
    if metadata.file_type().is_symlink() || !metadata.is_file() {
        return Err(ImmutableWriteError::Io(io::Error::new(
            io::ErrorKind::InvalidData,
            "immutable tool document is not a regular owner-scoped file",
        )));
    }
    if metadata.len() != content.len() as u64 {
        return Err(ImmutableWriteError::IdentityConflict);
    }
    let mut existing = Vec::new();
    std::fs::File::open(path)
        .map_err(ImmutableWriteError::Io)?
        .take((content.len() as u64).saturating_add(1))
        .read_to_end(&mut existing)
        .map_err(ImmutableWriteError::Io)?;
    if existing != content {
        return Err(ImmutableWriteError::IdentityConflict);
    }
    Ok(())
}

/// Read and verify the complete bytes named by a typed journal descriptor.
///
/// `session_dir` must be the artifact root derived from the journal currently
/// being loaded. The descriptor never supplies a path, so it cannot escape or
/// redirect the owner/session boundary. Length is checked before allocation
/// and SHA-256 is checked before UTF-8 decoding.
pub fn read_verified_persisted_result(
    session_dir: &Path,
    descriptor: &astra_services::session_journal::ToolResultArtifactDescriptor,
    max_bytes: u64,
) -> Result<String, String> {
    if !descriptor.document_kind.is_result() {
        return Err("runtime guidance cannot supply tool-result authority".to_string());
    }
    if descriptor.version
        != astra_services::session_journal::TOOL_RESULT_ARTIFACT_DESCRIPTOR_VERSION
    {
        return Err("unsupported persisted tool-result descriptor version".to_string());
    }
    if descriptor.call_id.trim().is_empty() || !is_valid_tool_result_run_id(&descriptor.run_id) {
        return Err("persisted tool-result descriptor has an empty identity".to_string());
    }
    if descriptor.byte_len > max_bytes {
        return Err(format!(
            "persisted tool result exceeds the {max_bytes}-byte verification limit"
        ));
    }
    if descriptor.content_sha256.len() != 64
        || !descriptor
            .content_sha256
            .bytes()
            .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
    {
        return Err("persisted tool-result descriptor has an invalid SHA-256 digest".to_string());
    }

    let file_path = run_scoped_result_path(session_dir, &descriptor.run_id, &descriptor.call_id);
    let path_metadata = std::fs::symlink_metadata(&file_path)
        .map_err(|error| format!("failed to inspect persisted result: {error}"))?;
    if path_metadata.file_type().is_symlink() || !path_metadata.is_file() {
        return Err("persisted tool result is not a regular owner-scoped file".to_string());
    }
    if path_metadata.len() != descriptor.byte_len {
        return Err("persisted tool-result byte length does not match its descriptor".to_string());
    }

    let mut file = std::fs::File::open(&file_path)
        .map_err(|error| format!("failed to open persisted result: {error}"))?;
    let mut bytes = Vec::with_capacity(
        usize::try_from(descriptor.byte_len)
            .map_err(|_| "persisted result is too large for this runtime".to_string())?,
    );
    file.by_ref()
        .take(max_bytes.saturating_add(1))
        .read_to_end(&mut bytes)
        .map_err(|error| format!("failed to read persisted result: {error}"))?;
    if u64::try_from(bytes.len()).ok() != Some(descriptor.byte_len) {
        return Err("persisted tool-result bytes changed while being read".to_string());
    }
    let actual_digest = format!("{:x}", Sha256::digest(&bytes));
    if actual_digest != descriptor.content_sha256 {
        return Err("persisted tool-result digest does not match its descriptor".to_string());
    }
    String::from_utf8(bytes)
        .map_err(|error| format!("persisted tool result is not valid UTF-8: {error}"))
}

fn valid_artifact_descriptor(
    descriptor: &astra_services::session_journal::ToolResultArtifactDescriptor,
) -> bool {
    descriptor.version == astra_services::session_journal::TOOL_RESULT_ARTIFACT_DESCRIPTOR_VERSION
        && !descriptor.call_id.trim().is_empty()
        && is_valid_tool_result_run_id(&descriptor.run_id)
        && descriptor.content_sha256.len() == 64
        && descriptor
            .content_sha256
            .bytes()
            .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
}

/// Parse a session-local logical tool-result handle without exposing a
/// filesystem path.
///
/// Handles use URL-safe Base64 rather than embedding provider-supplied
/// identities directly. The opaque payload carries the complete immutable
/// descriptor; a call id alone is not a physical artifact identity.
#[must_use]
fn parse_inline_artifact_uri(
    value: &str,
) -> Option<astra_services::session_journal::ToolResultArtifactDescriptor> {
    let encoded = value.strip_prefix(SESSION_TOOL_RESULT_ARTIFACT_URI_PREFIX)?;
    if encoded.is_empty()
        || !encoded
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
    {
        return None;
    }
    let decoded = URL_SAFE_NO_PAD.decode(encoded).ok()?;
    let handle: RunBoundArtifactHandle = serde_json::from_slice(&decoded).ok()?;
    let descriptor = astra_services::session_journal::ToolResultArtifactDescriptor {
        document_kind: handle.kind,
        version: handle.v,
        call_id: handle.call,
        run_id: handle.run,
        byte_len: handle.len,
        content_sha256: handle.sha256,
    };
    valid_artifact_descriptor(&descriptor).then_some(descriptor)
}

fn parse_artifact_reference(value: &str) -> Option<ArtifactReference> {
    let token = value.strip_prefix(SESSION_TOOL_RESULT_ARTIFACT_URI_PREFIX)?;
    if let Some((kind, digest)) = token.split_once('_')
        && matches!(kind, "result" | "guidance")
    {
        let kind = match kind {
            "result" => astra_services::session_journal::ToolResultDocumentKind::Result,
            "guidance" => astra_services::session_journal::ToolResultDocumentKind::RuntimeGuidance,
            _ => return None,
        };
        if digest.len() != 64
            || !digest
                .bytes()
                .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
        {
            return None;
        }
        return Some(ArtifactReference::Stored {
            kind,
            digest: digest.to_string(),
        });
    }
    // Published inline descriptors remain readable in durable histories.
    parse_inline_artifact_uri(value).map(ArtifactReference::Inline)
}

fn artifact_manifest_path(session_dir: &Path, digest: &str) -> PathBuf {
    tool_results_dir(session_dir)
        .join(ARTIFACT_MANIFESTS_SUBDIR)
        .join(format!("{digest}.json"))
}

/// Resolve a reference only inside the already-authorized owner/session store.
/// A stored descriptor is immutable and must match the digest and document kind
/// in the reference before the existing byte-verifying reader can use it.
fn resolve_session_tool_result_artifact_uri(
    session_dir: &Path,
    value: &str,
) -> Result<Option<astra_services::session_journal::ToolResultArtifactDescriptor>, String> {
    let reference = parse_artifact_reference(value)
        .ok_or_else(|| "artifact must be a valid artifact://session/tool-result/<opaque_token> handle; urn:astra:observation:* and urn:astra:evidence:* values are evidence citations, not artifact handles—omit artifact for live introspect or use the returned artifact://session/tool-result/<opaque_token> handle".to_string())?;
    let (kind, digest) = match reference {
        ArtifactReference::Inline(descriptor) => return Ok(Some(descriptor)),
        ArtifactReference::Stored { kind, digest } => (kind, digest),
    };
    let path = artifact_manifest_path(session_dir, &digest);
    let metadata = match std::fs::symlink_metadata(&path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(format!("failed to inspect tool-result manifest: {error}")),
    };
    if metadata.file_type().is_symlink() || !metadata.is_file() {
        return Err("tool-result manifest is not a regular owner-scoped file".to_string());
    }
    if metadata.len() > MAX_ARTIFACT_MANIFEST_BYTES as u64 {
        return Err("tool-result manifest exceeds the descriptor size limit".to_string());
    }
    let mut bytes = Vec::new();
    std::fs::File::open(&path)
        .map_err(|error| format!("failed to open tool-result manifest: {error}"))?
        .take(MAX_ARTIFACT_MANIFEST_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|error| format!("failed to read tool-result manifest: {error}"))?;
    if bytes.len() > MAX_ARTIFACT_MANIFEST_BYTES {
        return Err("tool-result manifest exceeds the descriptor size limit".to_string());
    }
    if format!("{:x}", Sha256::digest(&bytes)) != digest {
        return Err("tool-result manifest digest does not match its reference".to_string());
    }
    let descriptor: astra_services::session_journal::ToolResultArtifactDescriptor =
        serde_json::from_slice(&bytes)
            .map_err(|error| format!("invalid tool-result manifest: {error}"))?;
    if !valid_artifact_descriptor(&descriptor) || descriptor.document_kind != kind {
        return Err("tool-result manifest identity does not match its reference".to_string());
    }
    Ok(Some(descriptor))
}

/// Parse a result reference from a runtime-generated model projection. This is a
/// strict codec for the two persisted-output grammars emitted by this module;
/// it is not a classifier over arbitrary model text.  Typed message metadata
/// remains the preferred path, while this parser protects older in-memory
/// projections that have not yet been round-tripped through `Message`.
#[must_use]
pub fn parse_tool_result_artifact_projection(content: &str) -> Option<&str> {
    let body = content
        .trim()
        .strip_prefix(PERSISTED_TAG_OPEN)?
        .strip_suffix(PERSISTED_TAG_CLOSE)?
        .trim();
    for line in body.lines().map(str::trim) {
        let uri = if let Some(uri) = line.strip_prefix("Artifact handle: ") {
            uri.trim_end_matches('.')
        } else if let Some(rest) = line.strip_prefix("Recover with introspect(artifact=\"") {
            rest.split_once('\"')?.0
        } else {
            continue;
        };
        if let Some(reference) = parse_artifact_reference(uri)
            && reference.is_result()
        {
            return Some(uri);
        }
    }
    None
}

fn decode_result_window(
    bytes: &[u8],
    total_bytes: usize,
    offset: usize,
    max_bytes: usize,
) -> Result<PersistedToolResultWindow, String> {
    if offset == total_bytes {
        return Ok(PersistedToolResultWindow {
            content: String::new(),
            offset,
            next_offset: offset,
            total_bytes,
        });
    }

    let budget = bytes.len().min(max_bytes);
    let mut consumed = match std::str::from_utf8(&bytes[..budget]) {
        Ok(_) => budget,
        Err(error) if error.error_len().is_some() => {
            return Err(format!("persisted result is not valid UTF-8: {error}"));
        }
        Err(error) => error.valid_up_to(),
    };
    if consumed == 0 {
        // `bytes` includes up to three extra bytes, enough to complete one
        // valid UTF-8 scalar. Returning that scalar is preferable to an empty
        // non-terminal window, which would make recovery unable to progress.
        let scalar_len = utf8_scalar_len(bytes[0])
            .ok_or_else(|| "persisted result is not valid UTF-8".to_string())?;
        let scalar = bytes
            .get(..scalar_len)
            .ok_or_else(|| "persisted result ended inside a UTF-8 scalar".to_string())?;
        std::str::from_utf8(scalar)
            .map_err(|error| format!("persisted result is not valid UTF-8: {error}"))?;
        consumed = scalar_len;
    }
    let content = std::str::from_utf8(&bytes[..consumed])
        .map_err(|error| format!("persisted result is not valid UTF-8: {error}"))?
        .to_string();

    Ok(PersistedToolResultWindow {
        content,
        offset,
        next_offset: offset.saturating_add(consumed),
        total_bytes,
    })
}

/// Reserve a small part of a search page for the subject preceding a hit.
/// The literal itself takes priority, even in very short pages.
pub fn literal_search_lookbehind(needle: &str, max_bytes: usize) -> usize {
    (max_bytes / 4)
        .min(256)
        .min(max_bytes.saturating_sub(needle.len()))
}

fn read_verified_persisted_result_window(
    session_dir: &Path,
    descriptor: &astra_services::session_journal::ToolResultArtifactDescriptor,
    offset: usize,
    max_bytes: usize,
    find: Option<&str>,
) -> Result<Option<PersistedToolResultWindow>, String> {
    if !valid_artifact_descriptor(descriptor) {
        return Err("tool-result artifact handle has an invalid immutable descriptor".to_string());
    }
    let file_path = run_scoped_document_path(
        session_dir,
        &descriptor.run_id,
        &descriptor.call_id,
        descriptor.document_kind,
    );
    let metadata = match std::fs::symlink_metadata(&file_path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Err("tool-result artifact was not found in the active session".into());
        }
        Err(error) => return Err(format!("failed to inspect persisted result: {error}")),
    };
    if metadata.file_type().is_symlink() || !metadata.is_file() {
        return Err("persisted tool result is not a regular owner-scoped file".to_string());
    }
    if metadata.len() != descriptor.byte_len {
        return Err("persisted tool-result byte length does not match its handle".to_string());
    }

    let total =
        usize::try_from(descriptor.byte_len).map_err(|_| "persisted result is too large")?;
    if offset > total {
        return Err(format!(
            "offset {offset} is past the end of this {total}-byte tool result"
        ));
    }
    let mut file = std::fs::File::open(&file_path)
        .map_err(|error| format!("failed to open persisted result: {error}"))?;
    // Search during the integrity pass. Carry enough for a split match and
    // its subject, never returning a hit or miss before verification.
    let finder = find.map(memchr::memmem::Finder::new);
    let lookbehind = find.map_or(0, |needle| literal_search_lookbehind(needle, max_bytes));
    // Keep a three-byte lookbehind for arbitrary UTF-8 offsets. The bytes
    // returned below come from the hash pass, never from a second file read.
    let mut start = find.is_none().then_some(offset.saturating_sub(3));
    let mut window = Vec::with_capacity(total.min(max_bytes + 6));
    let mut digest = Sha256::new();
    let mut buffer = [0_u8; 64 * 1024];
    let mut consumed = 0;
    let mut carry = 0;
    while consumed < total {
        let count = (total - consumed).min(buffer.len() - carry);
        let end = carry + count;
        file.read_exact(&mut buffer[carry..end])
            .map_err(|error| format!("failed to verify persisted result: {error}"))?;
        digest.update(&buffer[carry..end]);
        let base = consumed - carry;
        consumed += count;
        if let Some(finder) = &finder
            && start.is_none()
            && consumed > offset
        {
            let from = offset.saturating_sub(base);
            start = finder.find(&buffer[from..end]).map(|pos| {
                let hit = from + pos;
                let mut begin = from + pos.saturating_sub(lookbehind);
                while begin < hit && buffer[begin] & 0xc0 == 0x80 {
                    begin += 1;
                }
                base + begin
            });
            if start.is_none() {
                carry = (lookbehind + finder.needle().len() - 1).min(end - from);
                buffer.copy_within(end - carry..end, 0);
            }
        }
        if let Some(pos) = start {
            let from = pos.saturating_sub(base);
            let len = (max_bytes + 6 - window.len()).min(end.saturating_sub(from));
            if len > 0 {
                window.extend_from_slice(&buffer[from..from + len]);
            }
            carry = 0;
        }
    }
    if format!("{:x}", digest.finalize()) != descriptor.content_sha256 {
        return Err("persisted tool-result digest does not match its handle".to_string());
    }
    let Some(pos) = start else {
        return Ok(None);
    };
    // Floor a copied mid-scalar cursor, so continuation can repeat a few
    // bytes but never silently skip evidence.
    let mut skip = offset.saturating_sub(pos);
    while skip > 0 && window.get(skip).is_some_and(|b| b & 0xc0 == 0x80) {
        skip -= 1;
    }
    decode_result_window(&window[skip..], total, pos + skip, max_bytes).map(Some)
}

pub fn artifact_find(args: &Value) -> Result<Option<&str>, String> {
    args.get("find")
        .map(|v| {
            v.as_str()
                .filter(|s| !s.trim().is_empty() && s.len() <= 256)
                .ok_or_else(|| "find requires a literal of 1–256 bytes".to_string())
        })
        .transpose()
}

/// Resolve the model-facing artifact fields accepted by `introspect`.
///
/// Returning `None` means this is an ordinary introspection request. A present
/// `artifact` field is always handled here, including malformed requests, so
/// callers never silently fall back to an unrelated runtime snapshot.
pub fn resolve_session_tool_result_artifact_request(
    session_dir: &Path,
    args: &Value,
) -> Option<Result<String, String>> {
    let artifact = args.get("artifact")?;
    let artifact = match artifact.as_str() {
        Some(value) => value,
        None => {
            return Some(Err(
                "artifact must be a session tool-result handle string".to_string()
            ));
        }
    };
    let descriptor = match resolve_session_tool_result_artifact_uri(session_dir, artifact) {
        Ok(Some(descriptor)) => descriptor,
        Ok(None) => {
            return Some(Err(
                "tool-result artifact was not found in the active session".to_string(),
            ));
        }
        Err(error) => return Some(Err(error)),
    };
    let (offset, max_bytes) =
        match astra_services::session_artifact_store::artifact_window_arguments(args) {
            Ok(window) => window,
            Err(error) => return Some(Err(error)),
        };
    let find = match artifact_find(args) {
        Ok(find) => find,
        Err(error) => return Some(Err(error)),
    };
    // Keep literal lookups focused. Sequential recovery amortizes the
    // full digest pass over a larger page without changing other artifacts.
    let max_bytes = match (args.get("max_bytes"), find) {
        (Some(_), _) => max_bytes,
        (None, Some(_)) => 2048,
        (None, None) => 32 * 1024,
    };

    Some(read_verified_persisted_result_window(session_dir, &descriptor, offset, max_bytes, find).map(
        |window| {
            let Some(window) = window else {
                return format!("No literal match in this tool-result artifact from byte {offset}.");
            };
            // Keep the caller's reference: old durable inline handles may not
            // have a compact manifest, and reading must not manufacture one.
            let handle = artifact;
            let continuation = if window.is_complete() {
                "Complete.".to_string()
            } else {
                format!(
                    "Continue with introspect(artifact=\"{handle}\", offset={}, max_bytes={max_bytes}).",
                    window.next_offset
                )
            };
            let document_label = if descriptor.document_kind.is_result() {
                ""
            } else {
                "Document: runtime guidance\n"
            };
            format!(
                "<tool-result-window>\n\
                 {document_label}\
                 Artifact handle: {handle}\n\
                 Bytes: [{}..{}) of {}\n\n\
                 {}\n\n\
                 {continuation}\n\
                 </tool-result-window>",
                window.offset, window.next_offset, window.total_bytes, window.content,
            )
        },
    ))
}

/// History, tool-result and Explain artifact readers put the byte interval
/// on the last header line. Only accept a complete frame. Never search the
/// document body for a header or use this observation as proof of a read.
pub(crate) fn delivered_artifact_range(text: &str) -> Option<std::ops::Range<usize>> {
    let (header, body) = text.split_once("\n\n")?;
    let line = header.lines().next_back()?.strip_prefix("Bytes: [")?;
    let (span, total) = line.split_once(") of ")?;
    let (start, end) = span.split_once("..")?;
    let start = start.parse::<usize>().ok()?;
    let end = end.parse::<usize>().ok()?;
    let rest = body.get(end.checked_sub(start)?..)?;
    (end <= total.parse().ok()? && rest.starts_with("\n\n")).then_some(start..end)
}

/// Return the storage directory for tool results under a session.
pub fn tool_results_dir(session_dir: &Path) -> PathBuf {
    session_dir.join(astra_services::session_artifact_store::LOCAL_SESSION_TOOL_RESULTS_DIR)
}

/// Return the canonical model-facing handle for one immutable artifact.
#[must_use]
pub fn session_tool_result_artifact_uri_for_descriptor(
    descriptor: &astra_services::session_journal::ToolResultArtifactDescriptor,
) -> String {
    let (_, digest) = encoded_artifact_manifest(descriptor);
    let kind = if descriptor.document_kind.is_result() {
        "result"
    } else {
        "guidance"
    };
    format!("{SESSION_TOOL_RESULT_ARTIFACT_URI_PREFIX}{kind}_{digest}")
}

fn encoded_artifact_manifest(
    descriptor: &astra_services::session_journal::ToolResultArtifactDescriptor,
) -> (Vec<u8>, String) {
    let bytes = serde_json::to_vec(descriptor)
        .expect("tool-result artifact descriptor serialization must be infallible");
    let digest = format!("{:x}", Sha256::digest(&bytes));
    (bytes, digest)
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

/// Return the encoded length of a valid UTF-8 scalar from its first byte.
/// Continuation bytes and invalid leading bytes deliberately return `None`.
fn utf8_scalar_len(first: u8) -> Option<usize> {
    match first {
        0x00..=0x7f => Some(1),
        0xc2..=0xdf => Some(2),
        0xe0..=0xef => Some(3),
        0xf0..=0xf4 => Some(4),
        _ => None,
    }
}

fn build_replacement(
    tool_call_id: &str,
    tool_name: &str,
    persisted_content: &str,
    artifact_uri: &str,
    preview_override: Option<&str>,
) -> (String, std::ops::Range<usize>) {
    let total_chars = persisted_content.chars().count();
    let byte_limit = super::sanitize::model_result_byte_budget(tool_name);
    // A call ID is also retained in the typed descriptor. An unusually long
    // display ID must not crowd out the verified handle or the preview.
    let tool_call_id = if byte_limit.is_some_and(|limit| tool_call_id.len() > limit / 2) {
        "[see artifact descriptor]"
    } else {
        tool_call_id
    };
    let default_preview;
    let preview = if let Some(limit) = byte_limit {
        let available =
            astra_tools::shell_ops::shell_preview_budget(limit).saturating_sub(tool_call_id.len());
        default_preview = astra_tools::shell_ops::bounded_shell_output(
            preview_override.unwrap_or(persisted_content),
            available,
        );
        &default_preview
    } else if let Some(preview) = preview_override {
        preview
    } else {
        default_preview = model_preview(tool_name, persisted_content, TOOL_RESULT_PREVIEW_CHARS);
        &default_preview
    };

    // Only trim generic previews. The task renderers already chose complete
    // boundaries and the final line can be the XML closing tag.
    let preview = if let Some(nl_pos) = preview.rfind('\n') {
        if byte_limit.is_none()
            && preview_override.is_none()
            && !matches!(tool_name, "task_output" | "task_list")
            && nl_pos > TOOL_RESULT_PREVIEW_CHARS / 2
        {
            &preview[..nl_pos]
        } else {
            preview
        }
    } else {
        preview
    };
    const FOOTER: &str = "\n...[truncated — full output is available through the session tool-result artifact, not workspace filesystem tools]\n";
    let replacement = format!(
        "{PERSISTED_TAG_OPEN}\n\
         Tool `{tool_name}` produced {total_chars} chars of output.\n\
         Tool result id: {tool_call_id}\n\
         Artifact handle: {artifact_uri}\n\
         Storage: session tool-result artifact.\n\
         Reading retained output requires an authorized artifact reader; the handle does not grant access. Do not search, copy, or read physical local session paths.\n\
         \n\
         Preview (~{prev_len} chars; structured head/tail when available):\n\
         {preview}{FOOTER}{PERSISTED_TAG_CLOSE}",
        prev_len = preview.chars().count(),
    );
    let end = replacement.len() - FOOTER.len() - PERSISTED_TAG_CLOSE.len();
    (replacement, end - preview.len()..end)
}

fn build_compact_replacement(tool_call_id: &str, tool_name: &str, artifact_uri: &str) -> String {
    format!(
        "{PERSISTED_TAG_OPEN}\n\
         Tool `{tool_name}` result `{tool_call_id}` was compacted.\n\
         Artifact handle: {artifact_uri}\n\
         Reading retained output requires an authorized artifact reader; the handle does not grant access.\n\
         {PERSISTED_TAG_CLOSE}"
    )
}

/// Private Edge result metadata. Consumed before journal or model projection.
pub const TASK_OUTPUT_PROJECTION_FIELD: &str = "task_output_projection";

pub(crate) const TASK_OUTPUT_PREVIEW_SEPARATOR: &str = "\nOutput preview:\n";

/// The task renderer escapes angle brackets in attributes. Clip between
/// complete rows so a separated clock value cannot become apparent output.
fn task_list_preview(xml: &str, budget: usize) -> Option<String> {
    const END: &str = "\n</background_tasks>";
    let (root, rows) = xml
        .trim()
        .strip_suffix("</background_tasks>")?
        .split_once('>')?;
    if !root.starts_with("<background_tasks ") {
        return None;
    }
    let remaining = budget.checked_sub(root.chars().count() + 1 + END.len())?;

    // The CLI can append recoverable groups after ordinary rows. Keep the
    // container intact and share the budget when both sections are large.
    let (tasks, groups) = if let Some((tasks, groups)) = rows.split_once("<agent_fanouts ") {
        let (attrs, entries) = groups
            .trim_end()
            .strip_suffix("</agent_fanouts>")?
            .split_once('>')?;
        // The CLI may already have capped this list. Sample only real groups,
        // then account for both that cap and any further omissions here.
        let (count, attrs) = attrs.strip_prefix("count=\"")?.split_once('"')?;
        let total = count.parse::<usize>().ok()?;
        let (_, extra) = attrs.strip_prefix(" visible=\"")?.split_once('"')?;
        let entries = entries
            .split_once("<truncated ")
            .map_or(entries, |(rows, _)| rows);
        let open =
            |shown| format!("\n<agent_fanouts count=\"{total}\" visible=\"{shown}\"{extra}>");
        let omitted = |hidden| format!("\n<truncated hidden=\"{hidden}\" />");
        let close = "\n</agent_fanouts>";
        let limit = if tasks.trim().is_empty() {
            remaining
        } else {
            remaining / 2
        };
        // Reserve the widest possible counters before selecting either edge.
        let overhead = open(total).chars().count() + omitted(total).len() + close.len();
        let (mut entries, shown) = task_rows_preview(entries, limit.checked_sub(overhead)?)?;
        let hidden = total.checked_sub(shown)?;
        if hidden > 0 {
            entries.push_str(&omitted(hidden));
        }
        (tasks, format!("{}{entries}{close}", open(shown)))
    } else {
        (rows, String::new())
    };
    let (tasks, _) = task_rows_preview(tasks, remaining.checked_sub(groups.chars().count())?)?;
    Some(format!("{root}>{tasks}{groups}{END}"))
}

fn task_row_cost(row: &str) -> usize {
    // Reserve maximum decimal widths so ticking clocks cannot displace a row.
    row.chars().count()
        + 1
        + [" elapsed_ms=\"", " no_recent_output_ms=\""]
            .iter()
            .filter_map(|key| row.split_once(key)?.1.split_once('"'))
            .map(|(digits, _)| 20usize.saturating_sub(digits.len()))
            .sum::<usize>()
}

fn task_rows_preview(rows: &str, budget: usize) -> Option<(String, usize)> {
    use std::{borrow::Cow, sync::LazyLock};

    const GAP: &str = "\n<!-- tasks omitted -->";
    // Only strip entire display attributes, never cut inside escaped text.
    // The same long shell command can occupy both title and command.
    static DISPLAY: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new(r#" (?:title|description|command|instruction)="[^"]*""#).unwrap()
    });
    fn edge(rows: &str, front: bool) -> Option<(&str, &str)> {
        if front {
            Some(rows.split_at(rows.find('>')? + 1))
        } else {
            let (rest, row) = rows.split_at(rows.rfind('<')?);
            Some((row, rest))
        }
    }

    let mut rows = rows.trim();
    if rows.is_empty() {
        return Some((String::new(), 0));
    }
    let mut shown = 0;
    let mut remaining = budget.checked_sub(GAP.len())?;
    let mut head = String::new();
    let mut tail = Vec::new();
    let mut front = true;
    let mut opposite_blocked = false;
    while !rows.is_empty() {
        let (row, rest) = edge(rows, front)?;
        let rest = rest.trim();
        if !(row.starts_with("<task ")
            || row.starts_with("<agent_fanout ")
            || row.starts_with("<truncated "))
            || !row.ends_with(" />")
        {
            return None;
        }
        let mut cost = task_row_cost(row);
        // Give both ends a chance to show their controls before spending
        // space on display text. A just-fitting title can hide the other end.
        let reserve = if cost <= remaining && !opposite_blocked && !rest.is_empty() {
            let (opposite, _) = edge(rest, !front)?;
            task_row_cost(&DISPLAY.replace_all(opposite, ""))
        } else {
            0
        };
        let mut displayed = Cow::Borrowed(row);
        if cost > remaining.saturating_sub(reserve) {
            let compact = DISPLAY.replace_all(row, "");
            let compact_cost = task_row_cost(&compact);
            if cost > remaining || compact_cost.saturating_add(reserve) <= remaining {
                cost = compact_cost;
                displayed = compact;
            }
        }
        if cost > remaining {
            if opposite_blocked {
                break;
            }
            // Leave this edge in the omitted middle. The other edge may
            // still hold a short task with an actionable control.
            opposite_blocked = true;
            front = !front;
            continue;
        }
        remaining -= cost;
        shown += usize::from(!row.starts_with("<truncated "));
        if front {
            head.push('\n');
            head.push_str(&displayed);
        } else {
            tail.push(displayed);
        }
        rows = rest;
        if !opposite_blocked {
            front = !front;
        }
    }
    if !rows.is_empty() {
        head.push_str(GAP);
    }
    for row in tail.into_iter().rev() {
        head.push('\n');
        head.push_str(&row);
    }
    Some((head, shown))
}

/// Keep task controls and the sampled log separate from the synthetic
/// omission notice. The artifact still retains the complete document.
pub(super) fn task_output_preview(
    persisted: &str,
    budget: usize,
) -> (String, Option<TaskOutputOmission>) {
    let Ok(Value::Object(mut object)) = serde_json::from_str::<Value>(persisted) else {
        return (
            astra_text_utils::credential_redaction::truncate_redacted_head_tail_chars(
                persisted, budget,
            ),
            None,
        );
    };
    let Some(Value::String(output)) = object.remove("output") else {
        return (truncate_preview(persisted, budget), None);
    };
    // A delegated task title can itself be longer than the preview.
    // The ID identifies the task and the title remains in the artifact.
    object.remove("title");
    // The terminal error often repeats the captured log. Keep its typed
    // facts and a bounded explanation before allocating space to output.
    if let Some(Value::String(error)) = object
        .get_mut("execution")
        .and_then(|execution| execution.get_mut("error"))
        && error.chars().count() > budget / 5
    {
        *error = astra_text_utils::credential_redaction::truncate_redacted_head_tail_chars(
            error,
            budget / 5,
        );
    }
    let controls = Value::Object(object).to_string();
    let header = format!("{controls}{TASK_OUTPUT_PREVIEW_SEPARATOR}");
    let remaining = budget.saturating_sub(header.chars().count());
    // Reserve the omission marker. An indivisible edit anchor can still
    // exceed the allowance, in which case retain only the controls.
    let (sample, marker) =
        astra_text_utils::credential_redaction::truncate_redacted_head_tail_chars_with_marker(
            &output,
            remaining.saturating_sub(64),
        );
    if remaining > 0 && sample.chars().count() <= remaining {
        let omission = marker.map(|marker| TaskOutputOmission {
            marker,
            output_bytes: output.len(),
        });
        (format!("{header}{sample}"), omission)
    } else {
        (truncate_preview(&controls, budget), None)
    }
}

pub(super) enum AgentPreview {
    List(Value),
    Report(Value, AgentToolResultStatusKind),
}

impl AgentPreview {
    pub(super) fn parse(content: &str) -> Option<Self> {
        use crate::orchestration::agent_result_wire::{
            AgentControlReceipt, DecodedAgentToolResult, agent_control_result_value,
            decode_agent_tool_result,
        };

        let value = agent_control_result_value(content)?;
        match decode_agent_tool_result(&value)? {
            DecodedAgentToolResult::ControlReceipt(AgentControlReceipt::List) => {
                Some(Self::List(value))
            }
            DecodedAgentToolResult::ChildResult(status) if status.report_text(&value).is_some() => {
                Some(Self::Report(value, status))
            }
            _ => None,
        }
    }

    pub(super) fn render(self, budget: usize) -> Option<String> {
        match self {
            Self::List(value) => render_agent_list_preview(value, budget),
            Self::Report(value, status) => ChildReportPreview::render(&value, status, budget),
        }
    }
}

/// A sample can establish progress, never full delivery. Keep the result and
/// collection fields of the child protocol out of this projection entirely.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ChildReportPreview {
    agent_id: String,
    run_id: Option<String>,
    status: AgentToolResultStatusKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    finish_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cancelled_by_user: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    instruction: Option<String>,
    incomplete: bool,
    result_head: String,
    result_tail: String,
}

impl ChildReportPreview {
    fn render(value: &Value, status: AgentToolResultStatusKind, budget: usize) -> Option<String> {
        use astra_text_utils::credential_redaction::truncate_redacted_head_tail_chars_with_marker;

        let report = value["result"].as_str()?;
        let cancelled_by_user = value["cancelled_by_user"].as_bool();
        let mut preview = Self {
            agent_id: value["agent_id"].as_str()?.to_owned(),
            run_id: value["run_id"].as_str().map(str::to_owned),
            status,
            finish_reason: None,
            error: None,
            reason: None,
            cancelled_by_user,
            instruction: (cancelled_by_user == Some(true))
                .then(|| "Do NOT respawn or retry.".into()),
            incomplete: true,
            result_head: String::new(),
            result_tail: String::new(),
        };
        let mut limit =
            budget.checked_sub(serde_json::to_string(&preview).ok()?.chars().count())?;
        // Keep the stop explanation beside the retained findings. Charge
        // escaped JSON and leave room for text even on a request-only refit.
        for (key, field) in [
            ("finish_reason", &mut preview.finish_reason),
            ("error", &mut preview.error),
            ("reason", &mut preview.reason),
        ] {
            let Some(detail) = value[key].as_str().filter(|s| !s.trim().is_empty()) else {
                continue;
            };
            let sample = astra_text_utils::credential_redaction::truncate_redacted_head_tail_chars(
                detail,
                160.min(limit / 2),
            );
            let cost = key.len() + 4 + serde_json::to_string(&sample).ok()?.chars().count();
            if cost <= limit / 2 {
                *field = Some(sample);
                limit -= cost;
            }
        }
        // JSON escaping can expand both slices. Refit the sanitized text,
        // never clip an escape or mistake a user-written notice for our gap.
        while limit > 0 {
            let (sample, gap) = truncate_redacted_head_tail_chars_with_marker(report, limit);
            let gap = gap.unwrap_or(sample.len()..sample.len());
            preview.result_head = sample[..gap.start].to_owned();
            preview.result_tail = sample[gap.end..].to_owned();
            let rendered = serde_json::to_string(&preview).ok()?;
            let size = rendered.chars().count();
            if size <= budget {
                return Some(rendered);
            }
            limit -= (size - budget).min(limit.div_ceil(2));
        }
        None
    }

    pub(crate) fn has_visible_report(text: &str) -> bool {
        serde_json::from_str::<Self>(text).is_ok_and(|preview| {
            preview.incomplete
                && preview.status.is_terminal()
                && !preview.agent_id.trim().is_empty()
                && (!preview.result_head.is_empty() || !preview.result_tail.is_empty())
        })
    }
}

/// Keep complete child controls in producer order. The full list remains
/// in the artifact. Do not let the poll clock shift the last visible row.
fn render_agent_list_preview(mut receipt: Value, budget: usize) -> Option<String> {
    let agents = std::mem::take(receipt["agents"].as_array_mut()?);
    receipt.as_object_mut()?.remove("observed_at_ms");
    receipt["truncated"] = Value::Bool(true);
    // Reserve the widest count and charge each escaped row just once. A
    // request-only refit can have less space than the full guidance alone.
    let total = receipt
        .get("agents_omitted")
        .and_then(Value::as_u64)
        .unwrap_or(0)
        .checked_add(agents.len() as u64)?;
    receipt["agents_omitted"] = total.into();
    let mut header = receipt.to_string().chars().count();
    if header > budget {
        receipt["instruction"] = "Missing means unknown.".into();
        header = receipt.to_string().chars().count();
    }
    let mut remaining = budget.checked_sub(header)?;
    let visible = receipt["agents"].as_array_mut()?;
    for mut row in agents {
        row.as_object_mut()?.retain(|field, _| {
            matches!(
                field.as_str(),
                "agent_id"
                    | "run_id"
                    | "status"
                    | "revision"
                    | "terminal"
                    | "tool_calls"
                    | "result_available"
            )
        });
        let cost = row.to_string().chars().count() + usize::from(!visible.is_empty());
        if cost <= remaining {
            remaining -= cost;
            visible.push(row);
        }
    }
    receipt["agents_omitted"] = (total - visible.len() as u64).into();
    Some(receipt.to_string())
}

/// Produce a useful first view of a persisted result without loading the
/// complete artifact into the next model request. Structured content results
/// put their most useful navigation links after a large page-content field;
/// taking the first bytes alone therefore turns a recoverable result into an
/// avoidable extra `introspect` round. Keep this projection structural and
/// bounded: it does not inspect user prose or infer a task-specific answer.
pub(super) fn model_preview(tool_name: &str, persisted: &str, budget: usize) -> String {
    if tool_name == "agent"
        && persisted.chars().count() > budget
        && let Some(preview) = AgentPreview::parse(persisted).and_then(|p| p.render(budget))
    {
        return preview;
    }
    if tool_name == "task_list"
        && persisted.chars().count() > budget
        && let Some(preview) = task_list_preview(persisted, budget)
    {
        return preview;
    }
    if tool_name == "task_output" {
        return task_output_preview(persisted, budget).0;
    }
    let Ok(Value::Object(object)) = serde_json::from_str::<Value>(persisted) else {
        return truncate_preview(persisted, budget);
    };
    if object.get("content").and_then(Value::as_str).is_some()
        && object.get("links").and_then(Value::as_array).is_some()
    {
        let mut projection = serde_json::Map::new();
        for key in [
            "url",
            "final_url",
            "status",
            "content_type",
            "metadata",
            "content_length",
            "truncated",
            "cached",
            "elapsed_ms",
        ] {
            if let Some(value) = object.get(key) {
                projection.insert(key.to_string(), value.clone());
            }
        }
        if let Some(links) = object.get("links").and_then(Value::as_array) {
            let link_budget = 6usize;
            let mut selected = Vec::with_capacity(link_budget.min(links.len()));
            selected.extend(links.iter().take(link_budget / 2).cloned());
            if links.len() > link_budget / 2 {
                selected.extend(links.iter().skip(links.len() - link_budget / 2).cloned());
            }
            projection.insert("links".to_string(), Value::Array(selected));
            if links.len() > link_budget {
                projection.insert(
                    "links_omitted".to_string(),
                    Value::from(links.len() - link_budget),
                );
            }
        }
        if let Some(content) = object.get("content").and_then(Value::as_str) {
            projection.insert(
                "content".to_string(),
                Value::String(head_tail_preview(content, budget / 3, budget / 3)),
            );
        }
        if let Ok(pretty) = serde_json::to_string_pretty(&Value::Object(projection)) {
            return truncate_preview(&pretty, budget);
        }
    }

    truncate_preview(persisted, budget)
}

fn truncate_preview(text: &str, budget: usize) -> String {
    let preview: String = text.chars().take(budget).collect();
    if preview.len() < text.len() {
        preview
    } else {
        text.to_string()
    }
}

fn head_tail_preview(text: &str, head_budget: usize, tail_budget: usize) -> String {
    if text.chars().count() <= head_budget.saturating_add(tail_budget) {
        return text.to_string();
    }
    let head: String = text.chars().take(head_budget).collect();
    let tail: String = text
        .chars()
        .rev()
        .take(tail_budget)
        .collect::<String>()
        .chars()
        .rev()
        .collect();
    format!("{head}\n[… preview middle omitted …]\n{tail}")
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tool_document_limit_rejects_new_artifacts_before_touching_disk() {
        assert!(check_tool_document_size(TOOL_RESULT_ARTIFACT_MAX_BYTES).is_ok());
        let temp = tempfile::tempdir().unwrap();
        let content = "é".repeat(TOOL_RESULT_ARTIFACT_MAX_BYTES / 2 + 1);
        let rejected = |error| {
            assert!(matches!(
                error,
                ToolResultPersistenceError::TooLarge { actual_bytes, max_bytes }
                    if actual_bytes == content.len() && max_bytes == TOOL_RESULT_ARTIFACT_MAX_BYTES
            ));
        };
        rejected(
            persist_tool_result_with_descriptor(temp.path(), "run", "call", "probe", &content)
                .unwrap_err(),
        );
        rejected(prepare_tool_result_for_compaction("run", "call", "probe", &content).unwrap_err());
        assert!(temp.path().read_dir().unwrap().next().is_none());
    }

    #[test]
    fn large_result_persisted_and_replaced() {
        let dir = tempfile::tempdir().unwrap();
        let content = format!("BEGIN{}END", "x".repeat(32 * 1024));
        let persisted = persist_tool_result_with_descriptor(
            dir.path(),
            "run-large",
            "call-42",
            "bash",
            &content,
        )
        .unwrap();
        let replacement = &persisted.replacement;
        assert!(replacement.contains(PERSISTED_TAG_OPEN));
        assert!(replacement.contains(PERSISTED_TAG_CLOSE));
        assert!(replacement.contains("bash"));
        assert!(replacement.contains("Tool result id: call-42"));
        assert!(replacement.contains(&format!(
            "Artifact handle: {}",
            session_tool_result_artifact_uri_for_descriptor(&persisted.descriptor)
        )));
        assert!(replacement.contains("session tool-result artifact"));
        assert!(replacement.contains("requires an authorized artifact reader"));
        for forbidden in [
            "introspect(artifact=",
            "read_file",
            "File:",
            "tool-results",
            "~/.astra",
        ] {
            assert!(!replacement.contains(forbidden));
        }
        assert_eq!(
            resolve_session_tool_result_artifact_uri(
                dir.path(),
                &session_tool_result_artifact_uri_for_descriptor(&persisted.descriptor)
            )
            .unwrap(),
            Some(persisted.descriptor.clone())
        );
        assert_eq!(
            read_verified_persisted_result(dir.path(), &persisted.descriptor, content.len() as u64)
                .unwrap(),
            content
        );
        assert!(replacement.len() <= astra_core::runtime_limits::SHELL_INLINE_BYTES);
        assert!(replacement.contains("BEGIN") && replacement.contains("END"));
        assert!(replacement.contains("[output truncated]"));
        assert_eq!(
            super::super::sanitize::truncate_tool_result_for_model("bash", replacement),
            *replacement,
            "the model projection must preserve the complete recovery handle and preview"
        );
    }

    #[test]
    fn typed_descriptor_verifies_exact_persisted_bytes_with_run_bound_handle() {
        let dir = tempfile::tempdir().unwrap();
        let content = "first line\nsecond line\n";
        let typed = persist_tool_result_with_descriptor(
            dir.path(),
            "run-authority",
            "call-authority",
            "agent",
            content,
        )
        .unwrap();

        assert_eq!(typed.descriptor.version, 1);
        assert_eq!(typed.descriptor.call_id, "call-authority");
        assert_eq!(typed.descriptor.run_id, "run-authority");
        assert_eq!(typed.descriptor.byte_len, content.len() as u64);
        assert_eq!(typed.descriptor.content_sha256.len(), 64);
        assert!(!typed.replacement.contains(&typed.descriptor.content_sha256));
        let handle = session_tool_result_artifact_uri_for_descriptor(&typed.descriptor);
        assert!(typed.replacement.contains(&handle));
        assert_eq!(
            resolve_session_tool_result_artifact_uri(dir.path(), &handle).unwrap(),
            Some(typed.descriptor.clone())
        );
        assert_eq!(
            read_verified_persisted_result(dir.path(), &typed.descriptor, 1024).unwrap(),
            content
        );
    }

    #[test]
    fn observation_reference_is_not_accepted_as_artifact_handle() {
        let dir = tempfile::tempdir().unwrap();
        let error = resolve_session_tool_result_artifact_request(
            dir.path(),
            &serde_json::json!({
                "artifact": "urn:astra:observation:durable:introspect:invocation_lifecycle"
            }),
        )
        .expect("present artifact must be validated")
        .expect_err("observation references are not artifact handles");
        assert!(error.contains("artifact://session/tool-result/<opaque_token>"));
        assert!(error.contains("evidence citations"));
        assert!(error.contains("omit artifact"));
    }

    #[test]
    fn result_and_guidance_share_invocation_but_not_artifact_authority() {
        use astra_services::session_journal::ToolResultDocumentKind;
        let dir = tempfile::tempdir().unwrap();
        let other_owner = tempfile::tempdir().unwrap();
        let result = persist_tool_result_with_descriptor(
            dir.path(),
            "run-1",
            "call-1",
            "probe",
            "RESULT-OK",
        )
        .unwrap();
        let full_guidance = "指令🦀: preserve complete recovery evidence.\n".repeat(500);
        let guidance = persist_tool_document_with_descriptor(
            dir.path(),
            "run-1",
            "call-1",
            "probe",
            &full_guidance,
            ToolResultDocumentKind::RuntimeGuidance,
            None,
        )
        .unwrap();
        assert_eq!(
            read_verified_persisted_result(dir.path(), &result.descriptor, 1024).unwrap(),
            "RESULT-OK"
        );
        assert!(read_verified_persisted_result(dir.path(), &guidance.descriptor, 100_000).is_err());
        assert!(!artifact_descriptor_matches_identity(
            &guidance.descriptor,
            Some("call-1"),
            Some("run-1")
        ));
        assert!(parse_tool_result_artifact_projection(&guidance.replacement).is_none());
        let mut message = serde_json::json!({"role":"tool", "tool_call_id":"call-1", TOOL_RESULT_RUN_ID_FIELD:"run-1"});
        assert!(
            mark_tool_result_artifact_descriptor(&mut message, Some(&guidance.descriptor)).is_err()
        );
        assert!(
            parse_tool_result_artifact_descriptor(
                &serde_json::to_value(&guidance.descriptor).unwrap()
            )
            .is_none()
        );
        let handle = session_tool_result_artifact_uri_for_descriptor(&guidance.descriptor);
        assert_eq!(
            resolve_session_tool_result_artifact_uri(dir.path(), &handle).unwrap(),
            Some(guidance.descriptor.clone())
        );
        let first = resolve_session_tool_result_artifact_request(
            dir.path(),
            &serde_json::json!({"artifact":handle,"offset":0,"max_bytes":257}),
        )
        .unwrap()
        .unwrap();
        assert!(first.contains("Document: runtime guidance"));
        let mut recovered = String::new();
        let mut offset = 0;
        loop {
            let window = read_verified_persisted_result_window(
                dir.path(),
                &guidance.descriptor,
                offset,
                257,
                None,
            )
            .unwrap()
            .unwrap();
            assert!(window.next_offset > offset);
            recovered.push_str(&window.content);
            if window.is_complete() {
                break;
            }
            offset = window.next_offset;
        }
        assert_eq!(recovered, full_guidance);
        assert!(
            read_verified_persisted_result_window(
                other_owner.path(),
                &guidance.descriptor,
                0,
                257,
                None
            )
            .is_err()
        );
        let mut wrong_run = guidance.descriptor.clone();
        wrong_run.run_id = "another-run".into();
        assert!(
            read_verified_persisted_result_window(dir.path(), &wrong_run, 0, 257, None).is_err()
        );
        assert!(matches!(
            persist_tool_document_with_descriptor(
                dir.path(),
                "run-1",
                "call-1",
                "probe",
                "different guidance",
                ToolResultDocumentKind::RuntimeGuidance,
                None
            ),
            Err(ToolResultPersistenceError::IdentityConflict { .. })
        ));
        let replay = persist_tool_document_with_descriptor(
            dir.path(),
            "run-1",
            "call-1",
            "probe",
            &full_guidance,
            ToolResultDocumentKind::RuntimeGuidance,
            None,
        )
        .unwrap();
        assert_eq!(replay.descriptor, guidance.descriptor);
        // Durable typed result metadata retains its result document identity.
        assert!(
            serde_json::to_value(&result.descriptor)
                .unwrap()
                .get("document_kind")
                .is_none()
        );
        let result_handle = session_tool_result_artifact_uri_for_descriptor(&result.descriptor);
        assert_eq!(
            resolve_session_tool_result_artifact_uri(dir.path(), &result_handle).unwrap(),
            Some(result.descriptor)
        );
    }

    #[test]
    fn descriptor_must_match_the_carrying_tool_message_identity() {
        let descriptor = astra_services::session_journal::ToolResultArtifactDescriptor {
            document_kind: Default::default(),
            version: astra_services::session_journal::TOOL_RESULT_ARTIFACT_DESCRIPTOR_VERSION,
            call_id: "call-bound".to_string(),
            run_id: "run-bound".to_string(),
            byte_len: 4,
            content_sha256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                .to_string(),
        };
        let mut message = serde_json::json!({
            "role": "tool",
            "tool_call_id": "call-bound",
            TOOL_RESULT_RUN_ID_FIELD: "run-bound",
        });
        assert_eq!(
            mark_tool_result_artifact_descriptor(&mut message, Some(&descriptor)),
            Ok(())
        );
        assert_eq!(
            tool_result_artifact_descriptor(&message),
            Some(descriptor.clone())
        );

        let mut mismatched = serde_json::json!({
            "role": "tool",
            "tool_call_id": "call-other",
            TOOL_RESULT_RUN_ID_FIELD: "run-other",
        });
        assert_eq!(
            mark_tool_result_artifact_descriptor(&mut mismatched, Some(&descriptor)),
            Err(ToolResultArtifactMetadataError::IdentityMismatch)
        );
        mismatched[TOOL_RESULT_ARTIFACT_DESCRIPTOR_FIELD] =
            serde_json::to_value(&descriptor).expect("descriptor serializes");
        assert!(
            tool_result_artifact_descriptor(&mismatched).is_none(),
            "a valid descriptor from another call/run is not recovery authority"
        );
    }

    #[test]
    fn typed_descriptor_rejects_content_tampering_and_oversize_before_materialization() {
        let dir = tempfile::tempdir().unwrap();
        let content = "trusted bytes\n";
        let typed = persist_tool_result_with_descriptor(
            dir.path(),
            "run-authority",
            "call-authority",
            "agent",
            content,
        )
        .unwrap();
        assert!(
            read_verified_persisted_result(
                dir.path(),
                &typed.descriptor,
                typed.descriptor.byte_len - 1,
            )
            .unwrap_err()
            .contains("verification limit")
        );

        let artifact = run_scoped_result_path(
            dir.path(),
            &typed.descriptor.run_id,
            &typed.descriptor.call_id,
        );
        std::fs::write(artifact, "forgedd bytes\n").unwrap();
        assert_eq!(content.len(), "forgedd bytes\n".len());
        assert!(
            read_verified_persisted_result(dir.path(), &typed.descriptor, 1024)
                .unwrap_err()
                .contains("digest")
        );
    }

    #[test]
    fn same_call_id_in_different_runs_keeps_both_descriptor_payloads() {
        let dir = tempfile::tempdir().unwrap();
        let first = persist_tool_result_with_descriptor(
            dir.path(),
            "run-first",
            "call-reused",
            "agent",
            "first run bytes",
        )
        .unwrap();
        let second = persist_tool_result_with_descriptor(
            dir.path(),
            "run-second",
            "call-reused",
            "agent",
            "second run bytes",
        )
        .unwrap();

        assert_eq!(
            read_verified_persisted_result(dir.path(), &first.descriptor, 1024).unwrap(),
            "first run bytes"
        );
        assert_eq!(
            read_verified_persisted_result(dir.path(), &second.descriptor, 1024).unwrap(),
            "second run bytes"
        );
        assert_ne!(
            run_scoped_result_path(dir.path(), "run-first", "call-reused"),
            run_scoped_result_path(dir.path(), "run-second", "call-reused")
        );

        let first_handle = session_tool_result_artifact_uri_for_descriptor(&first.descriptor);
        let second_handle = session_tool_result_artifact_uri_for_descriptor(&second.descriptor);
        assert_ne!(first_handle, second_handle);
        let first_window = resolve_session_tool_result_artifact_request(
            dir.path(),
            &serde_json::json!({"artifact": first_handle}),
        )
        .unwrap()
        .unwrap();
        let second_window = resolve_session_tool_result_artifact_request(
            dir.path(),
            &serde_json::json!({"artifact": second_handle}),
        )
        .unwrap()
        .unwrap();
        assert!(first_window.contains("first run bytes"));
        assert!(!first_window.contains("second run bytes"));
        assert!(second_window.contains("second run bytes"));
        assert!(!second_window.contains("first run bytes"));
    }

    #[test]
    fn run_bound_handle_fails_closed_when_immutable_bytes_are_tampered() {
        let dir = tempfile::tempdir().unwrap();
        let persisted = persist_tool_result_with_descriptor(
            dir.path(),
            "run-tamper",
            "call-tamper",
            "agent",
            "original bytes",
        )
        .unwrap();
        let handle = session_tool_result_artifact_uri_for_descriptor(&persisted.descriptor);
        let artifact = run_scoped_result_path(dir.path(), "run-tamper", "call-tamper");
        std::fs::write(artifact, "tampered bytes").unwrap();
        assert_eq!("original bytes".len(), "tampered bytes".len());

        let error = resolve_session_tool_result_artifact_request(
            dir.path(),
            &serde_json::json!({"artifact": handle}),
        )
        .unwrap()
        .unwrap_err();
        assert!(error.contains("digest"), "{error}");
    }

    #[test]
    fn same_run_and_call_with_different_bytes_is_an_identity_conflict() {
        let dir = tempfile::tempdir().unwrap();
        let first = persist_tool_result_with_descriptor(
            dir.path(),
            "run-stable",
            "call-stable",
            "agent",
            "first immutable bytes",
        )
        .unwrap();

        let error = persist_tool_result_with_descriptor(
            dir.path(),
            "run-stable",
            "call-stable",
            "agent",
            "conflicting bytes",
        )
        .unwrap_err();
        assert!(matches!(
            error,
            ToolResultPersistenceError::IdentityConflict { ref run_id, ref call_id, .. }
                if run_id == "run-stable" && call_id == "call-stable"
        ));
        assert_eq!(
            read_verified_persisted_result(dir.path(), &first.descriptor, 1024).unwrap(),
            "first immutable bytes"
        );
    }

    #[test]
    fn exact_replay_recovers_descriptor_after_artifact_publish() {
        let dir = tempfile::tempdir().unwrap();
        let first = persist_tool_result_with_descriptor(
            dir.path(),
            "run-replay",
            "call-replay",
            "agent",
            "acknowledged immutable bytes",
        )
        .unwrap();
        let replay = persist_tool_result_with_descriptor(
            dir.path(),
            "run-replay",
            "call-replay",
            "agent",
            "acknowledged immutable bytes",
        )
        .unwrap();
        assert_eq!(replay.descriptor, first.descriptor);
        assert_eq!(replay.replacement, first.replacement);
        let artifact = run_scoped_result_path(dir.path(), "run-replay", "call-replay");
        assert_eq!(
            std::fs::read_dir(artifact.parent().unwrap())
                .unwrap()
                .count(),
            1,
            "replay must retain one immutable file and no temporary residue"
        );
        assert_eq!(
            read_verified_persisted_result(dir.path(), &replay.descriptor, 1024).unwrap(),
            "acknowledged immutable bytes"
        );
        assert!(
            !tool_results_dir(dir.path())
                .join(format!("{}.txt", safe_filename_stem("call-replay")))
                .exists(),
            "replay must not recreate a second mutable result"
        );
    }

    #[test]
    fn immutable_replay_verifies_bytes_without_writing_a_temp_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("immutable");
        write_immutable_result(&path, b"exact").unwrap();
        let replay = |bytes: &[u8]| {
            write_immutable_result_with(&path, bytes, |_, _| panic!("rewrote immutable bytes"))
        };
        replay(b"exact").unwrap();
        assert!(matches!(
            replay(b"other"),
            Err(ImmutableWriteError::IdentityConflict)
        ));
    }

    #[test]
    fn child_preview_preserves_why_work_stopped_within_the_request_budget() {
        use crate::orchestration::agent_result_wire::project_wait_for_agent_status;
        use crate::orchestration_types::AgentStatus;

        let partial = "work retained\n".repeat(1000);
        let statuses = [
            AgentStatus::Interrupted {
                partial_result: partial.clone(),
                finish_reason: "budget_exhausted".into(),
            },
            AgentStatus::Failed {
                partial_result: partial.clone(),
                finish_reason: Some("provider_error".into()),
                error: "Upstream unavailable".into(),
            },
            AgentStatus::Cancelled {
                partial_result: partial,
                by_user: true,
                reason: "User cancelled".into(),
            },
        ];
        for status in statuses {
            let mut raw = project_wait_for_agent_status("worker", &status, None);
            raw["result_family"] = serde_json::json!("child_result");
            let rendered = AgentPreview::parse(&raw.to_string())
                .unwrap()
                .render(512)
                .unwrap();
            assert!(rendered.chars().count() <= 512);
            assert!(ChildReportPreview::has_visible_report(&rendered));
            let preview: Value = serde_json::from_str(&rendered).unwrap();
            for key in [
                "status",
                "finish_reason",
                "error",
                "reason",
                "cancelled_by_user",
            ] {
                assert_eq!(preview[key], raw[key], "{key}");
            }
            assert!(preview.get("result").is_none());
        }
    }

    #[test]
    fn bounded_agent_report_recovers_the_original_without_certifying_delivery() {
        use crate::orchestration::agent_result_wire::agent_tool_normal_result_available;
        use serde_json::json;

        for status in ["completed", "interrupted", "failed", "cancelled"] {
            let agent_id = "w".repeat(252);
            let source = json!({
                "result_family":"child_result", "agent_id":agent_id, "run_id":"f93441a3-986f-4755-8090-87cf3bd2baae",
                "status":status, "incomplete":status != "completed",
                "cancelled_by_user":status == "cancelled",
                "result":format!("HEAD {} TAIL", "📄\n\"\\\u{001b}".repeat(150)),
                "status_fingerprint":"never-progress", "duration_ms":123
            })
            .to_string();
            let dir = tempfile::tempdir().unwrap();
            let mut message = json!({"role":"tool","tool_call_id":"report","content":source});
            mark_tool_result_run_id(&mut message, Some("run")).unwrap();
            assert!(project_tool_result_for_request(dir.path(), &message, "agent", 64).is_none());
            let stored =
                project_tool_result_for_request(dir.path(), &message, "agent", 512).unwrap();
            let preview = &stored.replacement[stored.preview_range.unwrap()];
            assert!(preview.chars().count() <= 512);
            let partial: Value = serde_json::from_str(preview).unwrap();
            assert_eq!(partial["agent_id"], agent_id);
            assert_eq!(partial["run_id"], "f93441a3-986f-4755-8090-87cf3bd2baae");
            assert_eq!(partial["status"], status);
            if status == "cancelled" {
                assert_eq!(partial["cancelled_by_user"], true);
                assert!(
                    partial["instruction"]
                        .as_str()
                        .unwrap()
                        .contains("Do NOT respawn")
                );
            }
            assert_eq!(partial["incomplete"], true);
            assert!(partial.get("result").is_none());
            assert!(
                partial["result_head"]
                    .as_str()
                    .unwrap()
                    .starts_with("HEAD ")
            );
            assert!(partial["result_tail"].as_str().unwrap().ends_with(" TAIL"));
            assert!(!agent_tool_normal_result_available(&partial));
            assert_eq!(
                read_verified_persisted_result(
                    dir.path(),
                    &stored.descriptor,
                    stored.descriptor.byte_len
                )
                .unwrap(),
                source
            );
        }
    }

    #[test]
    fn request_projection_keeps_complete_agent_status_and_recovers_hidden_children() {
        use crate::orchestration::agent_result_wire::{
            AgentControlReceipt, DecodedAgentToolResult, decode_agent_tool_result,
        };
        use serde_json::json;

        let parent = "00000000-0000-4000-8000-000000000001";
        let agents: Vec<_> = (0..12)
            .map(|i| {
                let run = format!("00000000-0000-4000-8000-{i:012}");
                json!({
                    "agent_id": format!("worker_{parent}@{run}"), "run_id": run,
                    "parent_run_id": parent, "status": "failed", "terminal": true,
                    "description": "审阅\n\"📄\"".repeat(12), "revision": 2,
                    "tool_calls": 0, "result_available": true
                })
            })
            .collect();
        let source = json!({
            "result_family":"control_receipt", "action":"list", "success":true, "status":"ok",
            "parent_run_id":parent, "coverage":"in_memory", "agent_id":null, "observed_at_ms":42,
            "agents":agents, "instruction":"Keep prior terminal notices. ".repeat(15)
        })
        .to_string();
        let dir = tempfile::tempdir().unwrap();
        let mut message = json!({"role":"tool", "tool_call_id":"list", "content":source});
        mark_tool_result_run_id(&mut message, Some("run")).unwrap();
        assert!(project_tool_result_for_request(dir.path(), &message, "agent", 64).is_none());
        assert!(!tool_results_dir(dir.path()).exists());
        let stored = project_tool_result_for_request(dir.path(), &message, "agent", 512).unwrap();
        let preview = &stored.replacement[stored.preview_range.unwrap()];
        assert!(preview.chars().count() <= 512);
        let shown: Value = serde_json::from_str(preview).unwrap();
        assert!(matches!(
            decode_agent_tool_result(&shown),
            Some(DecodedAgentToolResult::ControlReceipt(
                AgentControlReceipt::List
            ))
        ));
        assert_eq!(shown["agents"][0]["agent_id"], agents[0]["agent_id"]);
        assert_eq!(shown["agents"][0]["run_id"], agents[0]["run_id"]);
        assert_eq!(shown["agents"][0]["status"], "failed");
        assert_eq!(
            shown["agents_omitted"],
            agents.len() - shown["agents"].as_array().unwrap().len()
        );
        let narrower: Value =
            serde_json::from_str(&AgentPreview::parse(preview).unwrap().render(320).unwrap())
                .unwrap();
        assert_eq!(narrower["agents"], json!([]));
        assert_eq!(narrower["agents_omitted"], agents.len());
        assert_eq!(
            read_verified_persisted_result(dir.path(), &stored.descriptor, source.len() as u64)
                .unwrap(),
            source
        );
    }

    #[test]
    fn request_projection_reuses_only_exact_recoverable_descriptors() {
        let dir = tempfile::tempdir().unwrap();
        let mut message =
            serde_json::json!({"role":"tool", "tool_call_id":"call", "content":"evidence"});
        mark_tool_result_run_id(&mut message, Some("run")).unwrap();
        let project = |message: &Value| {
            project_tool_result_for_request(dir.path(), message, "read_file", 512)
        };
        let stored = project(&message).unwrap();
        mark_tool_result_artifact_descriptor(&mut message, Some(&stored.descriptor)).unwrap();
        assert_eq!(project(&message).unwrap(), stored);

        let unused = tempfile::tempdir().unwrap();
        for (field, value) in [
            ("tool_call_id", "other"),
            (TOOL_RESULT_RUN_ID_FIELD, "other"),
            ("content", "tampered"),
        ] {
            let mut invalid = message.clone();
            invalid[field] = Value::from(value);
            assert!(
                project_tool_result_for_request(unused.path(), &invalid, "read_file", 512)
                    .is_none()
            );
        }
        assert!(!tool_results_dir(unused.path()).exists());
        let path = run_scoped_result_path(dir.path(), "run", "call");
        std::fs::write(&path, "tampered").unwrap();
        assert!(project(&message).is_none());
        assert_eq!(std::fs::read_to_string(path).unwrap(), "tampered");
    }

    #[test]
    fn partial_temp_write_failure_never_publishes_an_immutable_identity() {
        let dir = tempfile::tempdir().unwrap();
        let artifact = run_scoped_result_path(dir.path(), "run-partial", "call-partial");
        let error =
            write_immutable_result_with(&artifact, b"complete bytes", |file, _complete_bytes| {
                std::io::Write::write_all(file, b"partial")?;
                Err(io::Error::other("injected write failure"))
            })
            .unwrap_err();

        assert!(matches!(error, ImmutableWriteError::Io(_)));
        assert!(
            !artifact.exists(),
            "a partially written temp file must never establish final identity"
        );
        write_immutable_result(&artifact, b"complete bytes").unwrap();
        assert_eq!(std::fs::read(artifact).unwrap(), b"complete bytes");
    }

    #[test]
    fn descriptor_persistence_reports_filesystem_failures_as_io() {
        let dir = tempfile::tempdir().unwrap();
        let blocked_session_dir = dir.path().join("not-a-directory");
        std::fs::write(&blocked_session_dir, "file").unwrap();

        let error = persist_tool_result_with_descriptor(
            &blocked_session_dir,
            "run-io",
            "call-io",
            "agent",
            "bytes",
        )
        .unwrap_err();
        assert!(matches!(error, ToolResultPersistenceError::Io(_)));
    }

    #[test]
    fn persisted_result_storage_does_not_assume_reader_authority() {
        let dir = tempfile::tempdir().expect("tempdir");
        let content = "bounded evidence\n".repeat(2 * TOOL_RESULT_PREVIEW_CHARS);
        let stored = persist_tool_result_with_descriptor(
            dir.path(),
            "run-reader-authority",
            "call-reader-authority",
            "reader",
            &content,
        )
        .expect("persist result");
        let compact = prepare_tool_result_for_compaction(
            "run-reader-authority",
            "call-reader-authority",
            "reader",
            &content,
        )
        .expect("prepare compact result");

        for projection in [&stored.replacement, &compact.replacement] {
            assert_eq!(
                resolve_session_tool_result_artifact_uri(
                    dir.path(),
                    parse_tool_result_artifact_projection(projection).unwrap()
                )
                .unwrap(),
                Some(stored.descriptor.clone()),
                "neutral projection must retain the exact artifact identity"
            );
            assert!(
                !projection.contains("introspect("),
                "storage has no current reader authority; request assembly owns recovery instructions"
            );
        }
    }

    #[test]
    fn task_list_preview_keeps_waiting_task_after_oversized_first_row() {
        let command = "x".repeat(4096);
        let waiting = r#"<task id="question" kind="shell" status="waiting_for_input" live_control="available" stdin="true" />"#;
        let xml = format!(
            r#"<background_tasks count="2"><task id="build" kind="shell" status="running" title="{command}" command="{command}" stdin="false" />{waiting}</background_tasks>"#
        );
        let shown = model_preview("task_list", &xml, TOOL_RESULT_PREVIEW_CHARS);
        assert!(shown.contains(r#"id="build" kind="shell" status="running""#));
        assert!(shown.contains(waiting));

        // Even if the first row cannot fit without its display text, the
        // other end can still contain a short actionable task.
        let xml = format!(
            r#"<background_tasks count="2"><task id="build" status="running" output_ref="{command}" />{waiting}</background_tasks>"#
        );
        let shown = model_preview("task_list", &xml, 256);
        assert!(shown.contains(waiting));
        assert!(shown.contains("<!-- tasks omitted -->"));
        assert!(shown.chars().count() <= 256);
    }

    #[test]
    fn task_list_preview_reserves_both_edges_before_spending_on_titles() {
        let dir = tempfile::tempdir().unwrap();
        for size in [3000, 3200, 3260, 3300, 4096] {
            let command = format!("printf %s &quot;{}&quot;", "x".repeat(size));
            let mut xml = String::from(r#"<background_tasks count="6">"#);
            for (id, title) in [
                ("build", command.as_str()),
                ("a", "a"),
                ("b", "b"),
                ("c", "c"),
                ("d", "d"),
            ] {
                xml.push_str(&format!(
                    r#"<task id="{id}" kind="shell" status="running" live_control="available" elapsed_ms="50" title="{title}" stdin="false" command="{title}" outcome_unknown="false" cleanup_unconfirmed="false" />"#));
            }
            xml.push_str(r#"<task id="question" kind="shell" status="waiting_for_input" live_control="available" stdin="true" /></background_tasks>"#);
            let stored = persist_tool_result_with_descriptor(
                dir.path(),
                "run",
                &format!("list-{size}"),
                "task_list",
                &xml,
            )
            .unwrap();
            let shown = &stored.replacement[stored.preview_range.unwrap()];
            assert!(shown.contains(r#"id="build" kind="shell" status="running""#));
            assert!(shown.contains(r#"id="question" kind="shell" status="waiting_for_input" live_control="available" stdin="true""#), "{size}");
            assert!(shown.ends_with("</background_tasks>"));
            assert!(shown.chars().count() <= TOOL_RESULT_PREVIEW_CHARS);
        }
    }

    #[test]
    fn task_list_preview_bounds_nested_groups_without_splitting_attributes() {
        let title = "长任务 &quot; &gt;".repeat(250);
        let mut xml =
            String::from(r#"<background_tasks count="0"><agent_fanouts count="10" visible="8">"#);
        for id in 1..=8 {
            xml.push_str(&format!(
                r#"<agent_fanout id="{id}" title="{title}" status="completed" />"#
            ));
        }
        xml.push_str(r#"<truncated hidden="2" /></agent_fanouts></background_tasks>"#);
        let shown = model_preview("task_list", &xml, 320);
        assert!(shown.chars().count() <= 320);
        assert!(shown.contains(r#"<agent_fanout id="1" status="completed" />"#));
        let visible = shown.matches("<agent_fanout ").count();
        assert!(shown.contains(&format!(
            r#"<agent_fanouts count="10" visible="{visible}">"#
        )));
        assert!(shown.contains(&format!(r#"<truncated hidden="{}" />"#, 10 - visible)));
        assert!(shown.ends_with("</agent_fanouts>\n</background_tasks>"));

        // The default artifact path must not trim the last line of a
        // structured preview even when a long title fills most of it.
        let dir = tempfile::tempdir().unwrap();
        let stored =
            persist_tool_result_with_descriptor(dir.path(), "run", "list", "task_list", &xml)
                .unwrap();
        let preview = &stored.replacement[stored.preview_range.unwrap()];
        assert!(preview.contains(r#"<agent_fanout id="1""#));
        assert!(preview.contains(r#"<agent_fanouts count="10" visible="8">"#));
        assert!(preview.contains(r#"<truncated hidden="2" />"#));
        assert_eq!(
            read_verified_persisted_result(
                dir.path(),
                &stored.descriptor,
                stored.descriptor.byte_len
            )
            .unwrap(),
            xml
        );
        assert!(preview.ends_with("</agent_fanouts>\n</background_tasks>"));
    }

    #[test]
    fn task_output_preview_keeps_control_fields_before_long_logs() {
        let result = serde_json::json!({
            "task_id": "build", "title": "long job ".repeat(TOOL_RESULT_PREVIEW_CHARS),
            "output": format!("LOG_HEAD{}LOG_TAIL", "x".repeat(2 * TOOL_RESULT_PREVIEW_CHARS)),
            "status": "running", "terminal": false, "output_revision": 771, "wait_result": "output"
        });
        let replacement = persist_tool_result_with_descriptor(
            tempfile::tempdir().unwrap().path(),
            "run",
            "call",
            "task_output",
            &result.to_string(),
        )
        .unwrap()
        .replacement;
        for field in [
            r#""status":"running""#,
            r#""terminal":false"#,
            r#""output_revision":771"#,
            r#""wait_result":"output""#,
            "LOG_HEAD",
            "LOG_TAIL",
        ] {
            assert!(replacement.contains(field), "missing {field}");
        }
    }

    #[test]
    fn web_fetch_preview_preserves_structured_links_and_content_tail() {
        let dir = tempfile::tempdir().expect("tempdir");

        let content = format!(
            "page head\n{}\npage tail marker",
            "body ".repeat(2 * TOOL_RESULT_PREVIEW_CHARS)
        );
        let value = serde_json::json!({
            "url": "https://example.test/news",
            "content": content,
            "links": [
                {"href": "https://example.test/article", "text": "Article"},
                {"href": "https://example.test/other", "text": "Other"}
            ],
            "status": 200,
            "truncated": true
        });
        let raw = serde_json::to_string(&value).unwrap();
        let replacement = persist_tool_result_with_descriptor(
            dir.path(),
            "run-structured",
            "structured-call",
            "reader",
            &raw,
        )
        .expect("web result should be persisted")
        .replacement;

        assert!(replacement.contains("https://example.test/article"));
        assert!(replacement.contains("page tail marker"));
        assert!(replacement.contains("structured head/tail"));
    }

    #[test]
    fn large_single_line_json_is_persisted_without_rewriting_source_bytes() {
        let dir = std::env::temp_dir().join("trs_pretty_json");
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::create_dir_all(&dir);

        let rows: Vec<_> = (0..1500)
            .map(|idx| serde_json::json!({"slot_index": idx, "summary": format!("review {idx}")}))
            .collect();
        let content = serde_json::json!({
            "status": "completed",
            "results": rows
        })
        .to_string();
        assert!(content.len() > TOOL_RESULT_PREVIEW_CHARS);

        let persisted = persist_tool_result_with_descriptor(
            &dir,
            "run-json",
            "call-json",
            "agent_fanout",
            &content,
        )
        .unwrap();
        let replacement = persisted.replacement;
        let recovered =
            read_verified_persisted_result(&dir, &persisted.descriptor, content.len() as u64)
                .unwrap();

        assert!(replacement.contains("\"results\""), "{replacement}");
        assert_eq!(
            recovered, content,
            "artifact ranges must address exact source bytes"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn artifact_handles_are_opaque_and_round_trip_every_provider_call_id() {
        let provider_id = "call/with spaces: provider-owned 😀";
        let dir = tempfile::tempdir().unwrap();
        let descriptor = persist_tool_result_with_descriptor(
            dir.path(),
            "run/with spaces: runtime-owned 😀",
            provider_id,
            "read_file",
            "provider evidence",
        )
        .unwrap()
        .descriptor;
        let uri = session_tool_result_artifact_uri_for_descriptor(&descriptor);
        assert_eq!(
            resolve_session_tool_result_artifact_uri(dir.path(), &uri).unwrap(),
            Some(descriptor.clone())
        );
        assert!(!uri.contains(provider_id));
        assert!(!uri.contains(&descriptor.run_id));
        for invalid in [
            "artifact://session/tool-result/Y2FsbF9hYmMxMjM",
            "artifact://session/tool-result/",
            "artifact://session/tool-result/../other-session",
            "artifact://session/tool-result/call/child",
            "artifact://session/tool-result/call+child",
            "artifact://session/tool-result/call_abc-123",
            "file:///tmp/result.txt",
        ] {
            assert!(
                resolve_session_tool_result_artifact_uri(dir.path(), invalid).is_err(),
                "{invalid}"
            );
        }
    }

    #[test]
    fn compact_manifest_rejects_oversized_files_before_decoding() {
        let dir = tempfile::tempdir().unwrap();
        let persisted = persist_tool_result_with_descriptor(
            dir.path(),
            "run-bounded",
            "call-bounded",
            "read_file",
            "evidence",
        )
        .unwrap();
        let reference = session_tool_result_artifact_uri_for_descriptor(&persisted.descriptor);
        let (_, digest) = encoded_artifact_manifest(&persisted.descriptor);
        std::fs::File::create(artifact_manifest_path(dir.path(), &digest))
            .unwrap()
            .set_len(32 * 1024 * 1024)
            .unwrap();
        let error = resolve_session_tool_result_artifact_request(
            dir.path(),
            &serde_json::json!({"artifact":reference,"max_bytes":1}),
        )
        .unwrap()
        .unwrap_err();
        assert!(error.contains("manifest exceeds"), "{error}");
    }

    #[test]
    fn compact_manifest_publication_rejects_oversized_descriptors() {
        let dir = tempfile::tempdir().unwrap();
        let Err(error) = persist_tool_result_with_descriptor(
            dir.path(),
            "run-bounded",
            &"call".repeat(32 * 1024),
            "read_file",
            "evidence",
        ) else {
            panic!("oversized descriptor must not publish a reference");
        };
        assert!(
            matches!(error, ToolResultPersistenceError::Io(ref error)
            if error.kind() == io::ErrorKind::InvalidInput),
            "{error}"
        );
    }

    #[test]
    fn immutable_manifest_replay_recovers_after_nonregular_path_is_removed() {
        let dir = tempfile::tempdir().unwrap();
        let stored = persist_tool_result_with_descriptor(
            dir.path(),
            "run-recovery",
            "call-recovery",
            "read_file",
            "recoverable evidence",
        )
        .unwrap();
        let (_, digest) = encoded_artifact_manifest(&stored.descriptor);
        let path = artifact_manifest_path(dir.path(), &digest);
        std::fs::remove_file(&path).unwrap();
        std::fs::create_dir(&path).unwrap();
        let error = persist_tool_result_with_descriptor(
            dir.path(),
            "run-recovery",
            "call-recovery",
            "read_file",
            "recoverable evidence",
        )
        .unwrap_err();
        assert!(
            matches!(error, ToolResultPersistenceError::Io(ref error)
            if error.kind() == io::ErrorKind::InvalidData),
            "{error}"
        );
        std::fs::remove_dir(path).unwrap();
        let replay = persist_tool_result_with_descriptor(
            dir.path(),
            "run-recovery",
            "call-recovery",
            "read_file",
            "recoverable evidence",
        )
        .unwrap();
        assert_eq!(replay.descriptor, stored.descriptor);
        let result = resolve_session_tool_result_artifact_request(
            dir.path(),
            &serde_json::json!({"artifact":session_tool_result_artifact_uri_for_descriptor(&replay.descriptor)}),
        )
        .unwrap()
        .unwrap();
        assert!(result.contains("recoverable evidence"), "{result}");
    }

    #[cfg(unix)]
    #[test]
    fn immutable_replay_rejects_symlinks_for_payload_and_manifest() {
        for manifest in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let persisted = persist_tool_result_with_descriptor(
                dir.path(),
                "run-replay",
                "call-replay",
                "read_file",
                "evidence",
            )
            .unwrap();
            let path = if manifest {
                let (_, digest) = encoded_artifact_manifest(&persisted.descriptor);
                artifact_manifest_path(dir.path(), &digest)
            } else {
                run_scoped_result_path(dir.path(), "run-replay", "call-replay")
            };
            let target = dir.path().join("replay-target");
            let expected = std::fs::read(&path).unwrap();
            std::fs::rename(&path, &target).unwrap();
            std::os::unix::fs::symlink(&target, &path).unwrap();
            let error = persist_tool_result_with_descriptor(
                dir.path(),
                "run-replay",
                "call-replay",
                "read_file",
                "evidence",
            )
            .unwrap_err();
            assert!(
                matches!(error, ToolResultPersistenceError::Io(ref error)
                if error.kind() == io::ErrorKind::InvalidData),
                "{error}"
            );
            assert_eq!(std::fs::read(target).unwrap(), expected);
        }
    }

    #[test]
    fn compact_reference_recovers_persisted_evidence_in_its_own_session() {
        let owner = tempfile::tempdir().unwrap();
        let other = tempfile::tempdir().unwrap();
        let content = "Bounded evidence 日本語 😀\n".repeat(50);
        let persisted = persist_tool_result_with_descriptor(
            owner.path(),
            "run-reference",
            "call-reference",
            "read_file",
            &content,
        )
        .unwrap();
        let manifest = serde_json::to_vec(&persisted.descriptor).unwrap();
        let digest = format!("{:x}", Sha256::digest(&manifest));
        let reference = format!("{SESSION_TOOL_RESULT_ARTIFACT_URI_PREFIX}result_{digest}");
        let request = serde_json::json!({"artifact":reference,"max_bytes":65536});
        let recovered = resolve_session_tool_result_artifact_request(owner.path(), &request)
            .unwrap()
            .expect("a compact reference must recover its immutable result");
        assert!(recovered.contains(&content), "{recovered}");
        let denied = resolve_session_tool_result_artifact_request(other.path(), &request)
            .unwrap()
            .expect_err("another session cannot resolve the reference");
        assert!(
            denied.contains("not found in the active session"),
            "{denied}"
        );
    }

    #[test]
    fn compact_reference_rejects_corrupt_or_missing_manifest_without_rebinding() {
        let dir = tempfile::tempdir().unwrap();
        let first = persist_tool_result_with_descriptor(
            dir.path(),
            "run-first",
            "call-shared",
            "read_file",
            "FIRST",
        )
        .unwrap();
        let second = persist_tool_result_with_descriptor(
            dir.path(),
            "run-second",
            "call-shared",
            "read_file",
            "SECOND",
        )
        .unwrap();
        let first_ref = session_tool_result_artifact_uri_for_descriptor(&first.descriptor);
        let second_ref = session_tool_result_artifact_uri_for_descriptor(&second.descriptor);
        for (reference, expected) in [(&first_ref, "FIRST"), (&second_ref, "SECOND")] {
            let output = resolve_session_tool_result_artifact_request(
                dir.path(),
                &serde_json::json!({"artifact":reference}),
            )
            .unwrap()
            .unwrap();
            assert!(output.contains(expected), "{output}");
        }
        let (_, digest) = encoded_artifact_manifest(&first.descriptor);
        let path = artifact_manifest_path(dir.path(), &digest);
        std::fs::write(&path, serde_json::to_vec(&second.descriptor).unwrap()).unwrap();
        let error = resolve_session_tool_result_artifact_request(
            dir.path(),
            &serde_json::json!({"artifact":first_ref}),
        )
        .unwrap()
        .unwrap_err();
        assert_eq!(
            error,
            "tool-result manifest digest does not match its reference"
        );
        std::fs::remove_file(path).unwrap();
        let error = resolve_session_tool_result_artifact_request(
            dir.path(),
            &serde_json::json!({"artifact":first_ref}),
        )
        .unwrap()
        .unwrap_err();
        assert_eq!(
            error,
            "tool-result artifact was not found in the active session"
        );
        assert_eq!(
            read_verified_persisted_result(dir.path(), &first.descriptor, 1024).unwrap(),
            "FIRST"
        );
    }

    #[test]
    fn published_inline_reference_pages_without_a_compact_manifest() {
        let dir = tempfile::tempdir().unwrap();
        let content = "legacy evidence 日本語 😀\n".repeat(10);
        let stored = persist_tool_result_with_descriptor(
            dir.path(),
            "run-old",
            "call-old",
            "read_file",
            &content,
        )
        .unwrap();
        let descriptor = &stored.descriptor;
        let legacy = RunBoundArtifactHandle {
            kind: descriptor.document_kind,
            v: descriptor.version,
            run: descriptor.run_id.clone(),
            call: descriptor.call_id.clone(),
            len: descriptor.byte_len,
            sha256: descriptor.content_sha256.clone(),
        };
        let reference = format!(
            "{SESSION_TOOL_RESULT_ARTIFACT_URI_PREFIX}{}",
            URL_SAFE_NO_PAD.encode(serde_json::to_vec(&legacy).unwrap())
        );
        let (_, digest) = encoded_artifact_manifest(descriptor);
        std::fs::remove_file(artifact_manifest_path(dir.path(), &digest)).unwrap();
        let first = resolve_session_tool_result_artifact_request(
            dir.path(),
            &serde_json::json!({"artifact":reference,"max_bytes":16}),
        )
        .unwrap()
        .unwrap();
        assert!(
            first.contains(&reference),
            "legacy pagination must retain its available reference: {first}"
        );
        let tail = resolve_session_tool_result_artifact_request(
            dir.path(),
            &serde_json::json!({"artifact":reference,"offset":16,"max_bytes":65536}),
        )
        .unwrap()
        .unwrap();
        assert!(tail.contains("日本語 😀"), "{tail}");
    }

    #[test]
    fn artifact_default_window_delivers_a_medium_result_in_one_verified_read() {
        let dir = tempfile::tempdir().unwrap();
        let content = "line 01\n".repeat(4096);
        let persisted =
            persist_tool_result_with_descriptor(dir.path(), "run", "call", "bash", &content)
                .unwrap();
        let handle = session_tool_result_artifact_uri_for_descriptor(&persisted.descriptor);
        let read = |args| {
            resolve_session_tool_result_artifact_request(dir.path(), &args)
                .unwrap()
                .unwrap()
        };
        let page = read(serde_json::json!({"artifact":handle}));
        assert!(
            page.contains(&content) && page.contains("Complete."),
            "received {} bytes",
            page.len()
        );
        let small = read(serde_json::json!({"artifact":handle,"max_bytes":64}));
        assert!(small.contains("offset=64, max_bytes=64"));
    }

    #[test]
    fn artifact_search_keeps_the_subject_with_the_hit_across_chunk_boundaries() {
        let dir = tempfile::tempdir().unwrap();
        let subject = "西区审批：";
        let needle = "pending";
        let start = 64 * 1024 - subject.len() - 2;
        let source = format!(
            "{}😀{subject}{needle} {}",
            "x".repeat(start),
            "z".repeat(100)
        );
        let stored =
            persist_tool_result_with_descriptor(dir.path(), "run", "call", "bash", &source)
                .unwrap();
        let hit = source.find(needle).unwrap();
        let page = |offset, budget| {
            read_verified_persisted_result_window(
                dir.path(),
                &stored.descriptor,
                offset,
                budget,
                Some(needle),
            )
            .unwrap()
            .unwrap()
        };
        // There is room for the subject, but only part of the preceding emoji.
        let first = page(0, 4 * (subject.len() + 1));
        assert!(first.content.starts_with(&format!("{subject}{needle}")));
        assert_eq!(first.content, source[first.offset..first.next_offset]);
        assert!(first.content.len() <= 4 * (subject.len() + 1));
        assert_eq!(page(hit - 3, 64).offset, hit - 3);
        assert_eq!(page(0, needle.len()).content, needle);
    }

    #[test]
    fn artifact_find_verifies_cross_chunk_literals_and_respects_the_cursor() {
        let dir = tempfile::tempdir().unwrap();
        let start = 64 * 1024 - 2;
        let content = format!("{}中文.*tail", "x".repeat(start));
        let persisted =
            persist_tool_result_with_descriptor(dir.path(), "run", "call", "bash", &content)
                .unwrap();
        let handle = session_tool_result_artifact_uri_for_descriptor(&persisted.descriptor);
        let search = |offset, find: &str| {
            resolve_session_tool_result_artifact_request(
                dir.path(),
                &serde_json::json!({"artifact":handle,"find":find,"offset":offset,"max_bytes":8}),
            )
            .unwrap()
        };
        let hit = search(start, "中文.*").unwrap();
        assert!(
            hit.contains("中文.*") && hit.contains(&format!("offset={}", start + 8)),
            "{hit}"
        );
        assert!(
            search(start + 3, "中文.*")
                .unwrap()
                .contains("No literal match")
        );
        assert!(search(0, "中文.+").unwrap().contains("No literal match"));
        assert!(search(0, " ").is_err());
        assert!(search(0, &"中".repeat(86)).is_err());
        std::fs::write(
            run_scoped_result_path(dir.path(), "run", "call"),
            content.replace("tail", "edit"),
        )
        .unwrap();
        for needle in ["中文.*", "absent"] {
            assert!(search(0, needle).unwrap_err().contains("digest"));
        }
    }

    #[test]
    fn artifact_windows_round_trip_unicode_without_exposing_paths() {
        let dir = tempfile::tempdir().unwrap();
        let content = "前缀😀\n".repeat(128);
        let persisted = persist_tool_result_with_descriptor(
            dir.path(),
            "run-unicode",
            "call-unicode",
            "bash",
            &content,
        )
        .expect("setup must create a session artifact");

        let mut offset = 0;
        let mut recovered = String::new();
        while offset < content.len() {
            let window = read_verified_persisted_result_window(
                dir.path(),
                &persisted.descriptor,
                offset,
                7,
                None,
            )
            .unwrap()
            .expect("persisted result exists");
            assert!(window.next_offset > offset, "window must make progress");
            assert!(content.is_char_boundary(window.offset));
            assert!(content.is_char_boundary(window.next_offset));
            recovered.push_str(&window.content);
            offset = window.next_offset;
        }
        assert_eq!(recovered, content);

        let rendered = resolve_session_tool_result_artifact_request(
            dir.path(),
            &serde_json::json!({
                "artifact": session_tool_result_artifact_uri_for_descriptor(&persisted.descriptor),
                "max_bytes": 7,
            }),
        )
        .expect("artifact request is recognized")
        .expect("artifact request succeeds");
        assert!(rendered.contains(&format!(
            "Artifact handle: {}",
            session_tool_result_artifact_uri_for_descriptor(&persisted.descriptor)
        )));
        assert!(rendered.contains("Continue with introspect("));
        assert!(!rendered.contains(dir.path().to_string_lossy().as_ref()));
    }

    #[test]
    fn artifact_windows_normalize_non_boundary_and_preserve_cross_session_lookup() {
        let owner = tempfile::tempdir().unwrap();
        let other = tempfile::tempdir().unwrap();
        let content = "évidence\n".repeat(6_000);
        let persisted = persist_tool_result_with_descriptor(
            owner.path(),
            "run-boundary",
            "call-boundary",
            "grep",
            &content,
        )
        .unwrap();
        let window =
            read_verified_persisted_result_window(owner.path(), &persisted.descriptor, 1, 32, None)
                .expect("a stale cursor should be normalized")
                .expect("persisted result exists");
        assert_eq!(
            window.offset, 0,
            "the cursor must floor to the scalar start"
        );
        assert!(window.content.starts_with('é'));
        let request = serde_json::json!({
            "artifact": session_tool_result_artifact_uri_for_descriptor(&persisted.descriptor),
            "offset": 1, "max_bytes": 32,
        });
        let rendered = resolve_session_tool_result_artifact_request(owner.path(), &request)
            .expect("typed artifact request")
            .expect("owner artifact exists");
        assert!(rendered.contains("Bytes: [0.."), "{rendered}");
        let error = resolve_session_tool_result_artifact_request(other.path(), &request)
            .expect("typed artifact request")
            .expect_err("another session cannot read the artifact");
        assert!(error.contains("not found in the active session"), "{error}");
    }

    #[test]
    fn artifact_windows_fail_closed_for_corrupt_content() {
        let dir = tempfile::tempdir().unwrap();
        let content = b"valid prefix\xff";
        let path = run_scoped_result_path(dir.path(), "run-corrupt", "call-corrupt");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, content).unwrap();
        let descriptor = astra_services::session_journal::ToolResultArtifactDescriptor {
            document_kind: Default::default(),
            version: astra_services::session_journal::TOOL_RESULT_ARTIFACT_DESCRIPTOR_VERSION,
            call_id: "call-corrupt".into(),
            run_id: "run-corrupt".into(),
            byte_len: content.len() as u64,
            content_sha256: format!("{:x}", Sha256::digest(content)),
        };
        let error = read_verified_persisted_result_window(dir.path(), &descriptor, 0, 64, None)
            .expect_err("corrupt artifact must not yield partial evidence");
        assert!(error.contains("not valid UTF-8"), "{error}");
    }

    #[test]
    fn sanitizes_tool_call_id_for_filesystem() {
        let dir = tempfile::tempdir().unwrap();
        let content = "z".repeat(TOOL_RESULT_PREVIEW_CHARS + 10);
        let call_id = "call/../../etc/passwd";
        let persisted = persist_tool_result_with_descriptor(
            dir.path(),
            "run-sanitize",
            call_id,
            "bash",
            &content,
        )
        .unwrap();
        let path = run_scoped_result_path(dir.path(), "run-sanitize", call_id);
        let filename = path.file_name().unwrap().to_string_lossy();
        assert!(!filename.contains('/'));
        assert!(!filename.contains(".."));
        assert!(path.starts_with(dir.path()));
        assert_eq!(
            read_verified_persisted_result(dir.path(), &persisted.descriptor, content.len() as u64)
                .unwrap(),
            content
        );
    }

    #[test]
    fn preview_cuts_at_newline() {
        let dir = std::env::temp_dir().join("trs_preview_nl");
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::create_dir_all(&dir);

        // Build content with newlines
        let mut content = String::new();
        for i in 0..5000 {
            content.push_str(&format!("line {i}\n"));
        }

        let replacement =
            persist_tool_result_with_descriptor(&dir, "run-nl", "call-nl", "bash", &content)
                .unwrap()
                .replacement;
        // Preview should end at a clean newline
        assert!(replacement.contains("Preview"));
        assert!(replacement.contains("line "));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn fnv1a_64_known_vectors() {
        // empty string → offset basis
        assert_eq!(super::fnv1a_64(b""), 0xcbf29ce484222325);
        // "a" → well-known FNV-1a-64 value
        assert_eq!(super::fnv1a_64(b"a"), 0xaf63dc4c8601ec8c);
    }

    #[test]
    fn run_identity_is_idempotent_and_cannot_be_reassigned() {
        let mut message = serde_json::json!({"role": "tool", "content": "evidence"});
        mark_tool_result_run_id(&mut message, Some("run-a")).unwrap();
        mark_tool_result_run_id(&mut message, Some("run-a")).unwrap();
        let error = mark_tool_result_run_id(&mut message, Some("run-b")).unwrap_err();
        assert!(matches!(
            error,
            ToolResultRunIdentityError::Conflict { existing, requested }
                if existing == "run-a" && requested == "run-b"
        ));
        assert_eq!(tool_result_run_id(&message), Some("run-a"));
    }

    #[test]
    fn invalid_existing_run_identity_cannot_be_overwritten() {
        let mut message = serde_json::json!({
            "role": "tool",
            "content": "evidence",
            TOOL_RESULT_RUN_ID_FIELD: {"unexpected": "shape"},
        });
        assert_eq!(
            mark_tool_result_run_id(&mut message, Some("run-a")).unwrap_err(),
            ToolResultRunIdentityError::ExistingInvalid
        );
        assert_eq!(
            message[TOOL_RESULT_RUN_ID_FIELD],
            serde_json::json!({"unexpected": "shape"})
        );

        let mut invalid_string = serde_json::json!({
            "role": "tool",
            "content": "evidence",
            TOOL_RESULT_RUN_ID_FIELD: "run\nid",
        });
        assert_eq!(
            mark_tool_result_run_id(&mut invalid_string, Some("run-a")).unwrap_err(),
            ToolResultRunIdentityError::ExistingInvalid
        );
        assert_eq!(
            invalid_string[TOOL_RESULT_RUN_ID_FIELD],
            serde_json::json!("run\nid")
        );
    }

    #[test]
    fn verified_read_rejects_noncanonical_run_identity_before_path_resolution() {
        let dir = tempfile::tempdir().unwrap();
        let descriptor = astra_services::session_journal::ToolResultArtifactDescriptor {
            document_kind: Default::default(),
            version: astra_services::session_journal::TOOL_RESULT_ARTIFACT_DESCRIPTOR_VERSION,
            call_id: "call-a".to_string(),
            run_id: "run\nid".to_string(),
            byte_len: 1,
            content_sha256: format!("{:064x}", 0),
        };
        let error = read_verified_persisted_result(dir.path(), &descriptor, 64).unwrap_err();
        assert_eq!(
            error,
            "persisted tool-result descriptor has an empty identity"
        );
    }

    #[test]
    fn compact_projection_contains_one_verified_recovery_handle() {
        let dir = tempfile::tempdir().unwrap();
        let persisted = persist_tool_result_for_compaction(
            dir.path(),
            "run-compact",
            "call-compact",
            "read_file",
            &"evidence\n".repeat(500),
        )
        .unwrap();
        let reference = parse_tool_result_artifact_projection(&persisted.replacement)
            .expect("compact projection must use the canonical handle grammar");
        let descriptor = resolve_session_tool_result_artifact_uri(dir.path(), reference)
            .unwrap()
            .unwrap();
        assert_eq!(descriptor, persisted.descriptor);
        assert_eq!(
            read_verified_persisted_result(dir.path(), &descriptor, 64 * 1024).unwrap(),
            "evidence\n".repeat(500)
        );
    }
}
