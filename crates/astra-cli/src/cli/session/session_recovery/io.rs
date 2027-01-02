//! I/O primitives for session recovery: atomic writes, file locks, path helpers.
use astra_services::session_journal;

pub(crate) fn csl_log_path_for(session_id: &str) -> std::path::PathBuf {
    let store = astra_services::local_session_artifact_store();
    astra_services::SessionArtifactStore::session_path(&store, session_id, "conversation_log.jsonl")
        .expect("session id must resolve owner-bound conversation log path")
}

pub(crate) fn csl_store_base_dir() -> std::path::PathBuf {
    session_journal::local_owner_sessions_dir()
}

// Windows cannot flush a directory like a Unix file. The temporary file
// is still flushed before replacement, but the rename has no directory barrier.
#[cfg(windows)]
pub(crate) fn sync_parent_dir(_path: &std::path::Path) -> Result<(), String> {
    Ok(())
}

#[cfg(not(windows))]
pub(crate) fn sync_parent_dir(path: &std::path::Path) -> Result<(), String> {
    let Some(parent) = path.parent() else {
        return Ok(());
    };
    let dir = std::fs::File::open(parent)
        .map_err(|e| format!("open parent directory {}: {e}", parent.display()))?;
    dir.sync_all()
        .map_err(|e| format!("sync parent directory {}: {e}", parent.display()))
}

pub(crate) fn write_bytes_atomic(
    path: &std::path::Path,
    bytes: &[u8],
    label: &str,
) -> Result<(), String> {
    let parent = path
        .parent()
        .ok_or_else(|| format!("{label}: path {} has no parent directory", path.display()))?;
    std::fs::create_dir_all(parent)
        .map_err(|e| format!("{label}: create parent directory {}: {e}", parent.display()))?;
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| format!("{label}: invalid file name {}", path.display()))?;
    let tmp_path = parent.join(format!(".tmp-{file_name}"));
    {
        use std::io::Write;
        let mut file = std::fs::File::create(&tmp_path)
            .map_err(|e| format!("{label}: create temporary file {}: {e}", tmp_path.display()))?;
        file.write_all(bytes)
            .map_err(|e| format!("{label}: write temporary file {}: {e}", tmp_path.display()))?;
        file.sync_all()
            .map_err(|e| format!("{label}: sync temporary file {}: {e}", tmp_path.display()))?;
    }
    std::fs::rename(&tmp_path, path)
        .map_err(|e| format!("{label}: replace {}: {e}", path.display()))?;
    sync_parent_dir(path)
}

#[cfg(all(test, windows))]
#[test]
fn windows_recovery_replaces_existing_file() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("session").join("continuation.json");
    for data in [b"first", b"again"] {
        write_bytes_atomic(&path, data, "continuation").unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), data);
    }
}
