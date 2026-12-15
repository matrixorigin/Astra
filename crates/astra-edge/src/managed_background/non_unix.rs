//! Foreground-only managed-process boundary for platforms without the Unix
//! descriptor and process-group implementation.

use std::{
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
    sync::{
        OnceLock,
        atomic::{AtomicU64, Ordering},
    },
};

use tokio_util::sync::CancellationToken;

pub const FOREGROUND_ENV: &str = "ASTRA_EDGE_FOREGROUND";
pub const MANAGED_ENV: &str = "ASTRA_EDGE_MANAGED";

pub struct HandoffLock;

impl HandoffLock {
    pub fn keep_until_exit(self) {}
}

pub fn is_managed_child() -> bool {
    false
}

pub fn should_detach(args: &[String], _stdin_is_terminal: bool) -> bool {
    args.iter().any(|arg| arg == "--detach")
}

pub fn supervise(_executable: &Path, _args: &[String], _root: &Path) -> i32 {
    eprintln!(
        "Error: managed background Edge processes are not supported on this platform; run Edge in a foreground terminal"
    );
    1
}

pub fn management_exit_code(args: &[String], _root: &Path) -> Option<i32> {
    if matches!(
        args.first().map(String::as_str),
        Some("list" | "status" | "stop" | "logs")
    ) {
        eprintln!(
            "Error: managed background Edge commands are not supported on this platform; run Edge in a foreground terminal"
        );
        return Some(1);
    }
    None
}

pub fn prepare_child() -> io::Result<String> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "managed background Edge processes are not supported on this platform",
    ))
}

pub fn credential_handoff_dir() -> Option<PathBuf> {
    None
}

fn pending_credential_path(dir: &Path) -> PathBuf {
    dir.join("credential.next")
}

fn claimed_credential_path(dir: &Path) -> PathBuf {
    dir.join("credential.claimed")
}

#[cfg(windows)]
fn replace_file(source: &Path, destination: &Path) -> io::Result<()> {
    use std::os::windows::ffi::OsStrExt;

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn MoveFileExW(existing: *const u16, new: *const u16, flags: u32) -> i32;
    }

    const MOVEFILE_REPLACE_EXISTING: u32 = 1;
    const MOVEFILE_WRITE_THROUGH: u32 = 8;

    let source: Vec<u16> = source.as_os_str().encode_wide().chain(Some(0)).collect();
    let destination: Vec<u16> = destination
        .as_os_str()
        .encode_wide()
        .chain(Some(0))
        .collect();
    // SAFETY: both UTF-16 buffers are NUL-terminated and remain alive for the call.
    let replaced = unsafe {
        MoveFileExW(
            source.as_ptr(),
            destination.as_ptr(),
            MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
        )
    };
    if replaced == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

#[cfg(not(windows))]
fn replace_file(source: &Path, destination: &Path) -> io::Result<()> {
    fs::rename(source, destination)
}

pub fn queue_pending_credential(dir: &Path, token: &str) -> io::Result<()> {
    static TEMP_FILE_COUNTER: AtomicU64 = AtomicU64::new(0);

    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let sequence = TEMP_FILE_COUNTER.fetch_add(1, Ordering::Relaxed);
    let temporary = dir.join(format!(
        ".credential.next.{}.{}.{}.tmp",
        std::process::id(),
        nonce,
        sequence
    ));
    let result = (|| {
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)?;
        file.write_all(token.as_bytes())?;
        file.sync_all()?;
        drop(file);
        replace_file(&temporary, &pending_credential_path(dir))
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    result
}

pub fn claim_pending_credential(dir: &Path) -> io::Result<Option<String>> {
    match replace_file(&pending_credential_path(dir), &claimed_credential_path(dir)) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    match fs::read_to_string(claimed_credential_path(dir)) {
        Ok(token) if token.trim().is_empty() => {
            finish_claim(dir);
            Ok(None)
        }
        Ok(token) => Ok(Some(token.trim().to_string())),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

pub fn finish_claim(dir: &Path) {
    let _ = fs::remove_file(claimed_credential_path(dir));
}

pub fn lock_credential_handoff(_dir: Option<&Path>) -> Option<HandoffLock> {
    None
}

pub fn shutdown_token() -> CancellationToken {
    static SHUTDOWN: OnceLock<CancellationToken> = OnceLock::new();
    SHUTDOWN.get_or_init(CancellationToken::new).clone()
}

pub fn shutdown_requested() -> bool {
    false
}

pub fn connection_shutdown() -> CancellationToken {
    CancellationToken::new()
}

pub async fn until_starting_command_lost() {
    std::future::pending::<()>().await;
}

pub fn install_shutdown_listener() {}

pub fn spawn_log_rotator() {}

pub fn note_phase(_phase: &str) {}

pub fn withdraw_connection_readiness() {}

pub fn current_phase_epoch() -> u64 {
    0
}

pub fn signal_ready_for_epoch(_epoch: u64) {}

pub fn readiness_abandoned() -> bool {
    false
}

#[cfg(test)]
mod tests {
    #[test]
    fn windows_foreground_edge_rejects_management_commands() {
        for command in ["list", "status", "stop", "logs"] {
            let args = vec![command.to_string()];
            assert_eq!(
                super::management_exit_code(&args, std::path::Path::new("unused")),
                Some(1)
            );
        }
        assert_eq!(
            super::management_exit_code(&["--help".to_string()], std::path::Path::new("unused")),
            None
        );
    }

    #[test]
    fn explicit_detach_is_rejected() {
        assert!(super::should_detach(&["--detach".to_string()], true));
        assert!(!super::should_detach(&["--foreground".to_string()], true));
    }

    #[test]
    fn credential_handoff_replaces_unfinished_claim_and_cleans_up() {
        let dir = tempfile::tempdir().unwrap();
        super::queue_pending_credential(dir.path(), "first-token").unwrap();
        assert_eq!(
            super::claim_pending_credential(dir.path())
                .unwrap()
                .as_deref(),
            Some("first-token")
        );

        super::queue_pending_credential(dir.path(), "second-token").unwrap();
        assert_eq!(
            super::claim_pending_credential(dir.path())
                .unwrap()
                .as_deref(),
            Some("second-token")
        );
        super::finish_claim(dir.path());
        assert_eq!(super::claim_pending_credential(dir.path()).unwrap(), None);
    }

    #[test]
    fn latest_pending_credential_wins() {
        let dir = tempfile::tempdir().unwrap();
        super::queue_pending_credential(dir.path(), "old-token").unwrap();
        super::queue_pending_credential(dir.path(), "new-token").unwrap();
        assert_eq!(
            super::claim_pending_credential(dir.path())
                .unwrap()
                .as_deref(),
            Some("new-token")
        );
        super::finish_claim(dir.path());
    }
}
