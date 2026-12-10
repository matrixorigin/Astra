// Test utilities shared between lib.rs and main.rs.
// Both targets compile the same cli/ source files, so both need
// access to `HomeGuard`, `CredentialsGuard`, and other helpers
// under `crate::tests`.

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, Mutex, MutexGuard};

/// A memory handoff that remains pending until a test explicitly releases it.
pub(crate) struct MemoryHandoffGate {
    pub started: tokio::sync::oneshot::Receiver<String>,
    pub release: tokio::sync::oneshot::Sender<()>,
    pub completed: tokio::sync::oneshot::Receiver<()>,
}

struct GatedMemoryHandoff {
    started: Mutex<Option<tokio::sync::oneshot::Sender<String>>>,
    release: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    completed: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    fail: bool,
}

pub(crate) fn gated_memory_handoff(
    fail: bool,
) -> (
    std::sync::Arc<dyn astra_runtime::turn::cloud::memoria_compact::MemoriaPort>,
    MemoryHandoffGate,
) {
    let (started_tx, started) = tokio::sync::oneshot::channel();
    let (release, release_rx) = tokio::sync::oneshot::channel();
    let (completed_tx, completed) = tokio::sync::oneshot::channel();
    (
        std::sync::Arc::new(GatedMemoryHandoff {
            started: Mutex::new(Some(started_tx)),
            release: Mutex::new(Some(release_rx)),
            completed: Mutex::new(Some(completed_tx)),
            fail,
        }),
        MemoryHandoffGate {
            started,
            release,
            completed,
        },
    )
}

#[async_trait::async_trait]
impl astra_runtime::turn::cloud::memoria_compact::MemoriaPort for GatedMemoryHandoff {
    async fn schedule_session_finalization(&self, session_id: &str) -> Result<bool, String> {
        let started = self.started.lock().unwrap().take().expect("one handoff");
        let release = self.release.lock().unwrap().take().expect("one handoff");
        started
            .send(session_id.to_owned())
            .map_err(|_| "test dropped handoff".to_string())?;
        release
            .await
            .map_err(|_| "test dropped handoff".to_string())?;
        let _ = self
            .completed
            .lock()
            .unwrap()
            .take()
            .expect("one handoff")
            .send(());
        if self.fail {
            Err("simulated failure".into())
        } else {
            Ok(true)
        }
    }

    async fn retrieve_ext(
        &self,
        _query: &str,
        _session: Option<&str>,
        _top_k: usize,
        _filter: bool,
    ) -> Result<
        Vec<astra_runtime::turn::cloud::memoria_compact::MemoriaMemory>,
        astra_runtime::turn::cloud::memoria_compact::MemoriaOperationError,
    > {
        unreachable!("handoff must only schedule finalization")
    }

    async fn store(
        &self,
        _content: &str,
        _kind: &str,
        _session: Option<&str>,
        _trust: Option<&str>,
    ) -> Result<String, String> {
        unreachable!("handoff must only schedule finalization")
    }

    async fn purge_working(&self, _session: &str) -> Result<u64, String> {
        unreachable!("handoff must only schedule finalization")
    }
}

pub(crate) fn mock_model_catalog_json(names: &[&str]) -> serde_json::Value {
    let items = names
        .iter()
        .map(|name| {
            serde_json::json!({
                    "offering_id": format!("offer-{name}"),
                    "access_id": "self-hosted",
                    "access_kind": "self_hosted",
                    "access_label": "Self-hosted",
                    "execution_placement": "server",
                    "name": name,
                    "provider": "openai",
                    "description": null,
                    "is_active": true,
                    "context_window": 200_000,
                    "max_completion_tokens": null,
                    "architecture": null,
                    "thinking_capability": null
            })
        })
        .collect::<Vec<_>>();
    serde_json::json!({
        "items": items,
        "next_cursor": null,
        "limit": 50,
        "total": names.len(),
        "catalog_revision": "sha256:test-catalog"
    })
}

pub(crate) fn mock_model_access_json(names: &[&str]) -> serde_json::Value {
    let offerings = mock_model_catalog_json(names)
        .get("items")
        .cloned()
        .unwrap_or_else(|| serde_json::json!([]));
    let default_offering_id = offerings
        .as_array()
        .and_then(|items| items.first())
        .and_then(|item| item.get("offering_id"))
        .cloned()
        .unwrap_or(serde_json::Value::Null);
    serde_json::json!({
        "accesses": [{
            "id": "self-hosted",
            "kind": "self_hosted",
            "label": "Self-hosted",
            "execution_placement": "server",
            "status": if names.is_empty() { "action_required" } else { "ready" },
            "reason": if names.is_empty() {
                serde_json::Value::String("no_eligible_offerings".to_string())
            } else {
                serde_json::Value::Null
            },
            "usable": !names.is_empty(),
            "retry_after_seconds": null,
            "available_model_count": names.len(),
            "actions": if names.is_empty() {
                serde_json::json!(["contact_administrator"])
            } else {
                serde_json::json!([])
            }
        }],
        "offerings": offerings,
        "default_offering_id": default_offering_id,
        "next_cursor": null,
        "limit": 50,
        "total": names.len(),
        "catalog_revision": "sha256:test-catalog",
        "observed_at": "2026-07-20T00:00:00Z"
    })
}

/// Acknowledge the current batched sync protocol in local HTTP fixtures.
pub(crate) fn mock_sync_outbox_batch_ack(body: &serde_json::Value) -> serde_json::Value {
    assert_eq!(body["schema_version"], 1);
    let events = body["events"].as_array().expect("batched sync events");
    assert!(!events.is_empty());
    serde_json::json!({
        "schema_version": 1,
        "acks": events.iter().map(|event| serde_json::json!({
            "record_id": event["event_id"].as_str().expect("event identity"),
            "payload_hash": event["metadata"]["sync_outbox"]["payload_hash"].as_str().expect("payload hash"),
            "ingestion_status": "created",
        })).collect::<Vec<_>>(),
        "rejections": [],
    })
}

// ── Safe env helpers ───────────────────────────────────────────────────
//
// Centralised wrappers for `std::env::set_var` and `std::env::remove_var`.
// These functions are marked `unsafe` because they mutate process-global
// state, which is UB when concurrent with any other std::env read/write
// (including `var`/`var_os`/`vars`).
//
// SAFETY: Callers must ensure single-threaded access to the environment.
// All tests using these helpers MUST be annotated with
// `#[serial_test::serial]` so that only one test mutates the environment
// at a time (single-SUP safety net). Production guards (EnvGuard,
// ChatTurnSnapshotGuard, etc.) enforce this contract via their own
// scoped guard + Drop patterns.
//
// This is the single source of truth for all SAFETY documentation
// around env mutation in the astra-cli crate.

/// # Safety
///
/// Caller must ensure no concurrent access to the environment.
/// See module-level SAFETY note above.
pub(crate) unsafe fn set_var_serial<K, V>(key: K, value: V)
where
    K: AsRef<std::ffi::OsStr>,
    V: AsRef<std::ffi::OsStr>,
{
    unsafe {
        std::env::set_var(key, value);
    }
}

/// # Safety
///
/// Caller must ensure no concurrent access to the environment.
/// See module-level SAFETY note above.
pub(crate) unsafe fn remove_var_serial<K>(key: K)
where
    K: AsRef<std::ffi::OsStr>,
{
    unsafe {
        std::env::remove_var(key);
    }
}

// ── HomeGuard ──────────────────────────────────────────────────────────

#[cfg(unix)]
pub(crate) fn run_home_fixture(test: &str, workspace_env: &str, workspace: &Path, home: &Path) {
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test])
        .env(workspace_env, workspace)
        .env("HOME", home)
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&child.stdout);
    assert!(
        child.status.success() && stdout.contains("1 passed"),
        "{test} with HOME={}:\n{stdout}\n{}",
        home.display(),
        String::from_utf8_lossy(&child.stderr),
    );
}

#[derive(Debug)]
pub(crate) struct HomeGuard {
    prev: Option<OsString>,
    current: PathBuf,
    _dir: Option<tempfile::TempDir>,
}

impl HomeGuard {
    fn set_impl(path: PathBuf, dir: Option<tempfile::TempDir>) -> Self {
        let prev = std::env::var_os("HOME");
        // SAFETY: Tests using HomeGuard are #[serial_test::serial] —
        // only one test manipulates HOME at a time.
        unsafe {
            set_var_serial("HOME", &path);
        }
        Self {
            prev,
            current: path,
            _dir: dir,
        }
    }

    pub(crate) fn temp() -> Self {
        let dir = test_temp_dir();
        Self::set_impl(dir.path().to_path_buf(), Some(dir))
    }

    pub(crate) fn set(path: impl AsRef<Path>) -> Self {
        Self::set_impl(path.as_ref().to_path_buf(), None)
    }

    pub(crate) fn path(&self) -> &Path {
        &self.current
    }
}

impl Drop for HomeGuard {
    fn drop(&mut self) {
        // SAFETY: Tests using HomeGuard are #[serial_test::serial].
        unsafe {
            match &self.prev {
                Some(v) => set_var_serial("HOME", v),
                None => remove_var_serial("HOME"),
            }
        }
    }
}

// ── CredentialsGuard ───────────────────────────────────────────────────

/// Test isolation for credentials without mutating process env vars.
///
/// The override is process-wide so credential reads on tokio worker threads,
/// `spawn_blocking`, and ordinary spawned threads resolve to the same temp
/// directory. The credentials crate serializes active overrides.
pub(crate) struct CredentialsGuard {
    _dir: tempfile::TempDir,
    _guard: astra_credentials::CredentialsDirOverrideGuard,
}

pub(crate) fn isolate_credentials() -> CredentialsGuard {
    let dir = test_temp_dir();
    let guard = astra_credentials::set_test_credentials_dir(dir.path().to_path_buf());
    CredentialsGuard {
        _dir: dir,
        _guard: guard,
    }
}

/// RAII guard for process environment mutations in serial tests.
///
/// Environment variables are process-global, so every test using this guard
/// must also use `#[serial_test::serial]` when other tests read the same key.
pub(crate) struct ProcessEnvGuard {
    key: &'static str,
    previous: Option<String>,
}

impl ProcessEnvGuard {
    pub(crate) fn remove(key: &'static str) -> Self {
        let previous = std::env::var(key).ok();
        unsafe {
            std::env::remove_var(key);
        }
        Self { key, previous }
    }
}

impl Drop for ProcessEnvGuard {
    fn drop(&mut self) {
        unsafe {
            match &self.previous {
                Some(value) => std::env::set_var(self.key, value),
                None => std::env::remove_var(self.key),
            }
        }
    }
}

// ── Session Journal Isolation ──────────────────────────────────────────

/// Create a temp dir on the workspace target filesystem, avoiding
/// ENOSPC from small `/tmp` tmpfs mounts during highly-parallel test
/// runs. `ASTRA_TEST_TMPDIR` is the explicit override; otherwise use
/// Cargo's test temp root or `target/test-tmp` under the workspace.
pub(crate) fn test_temp_dir() -> tempfile::TempDir {
    use std::sync::OnceLock;

    static BASES: OnceLock<Vec<PathBuf>> = OnceLock::new();
    let bases = BASES.get_or_init(|| {
        let pid = std::process::id();
        let process_base = |root: PathBuf| root.join(format!("astra-cli-{pid}"));
        let mut bases = Vec::new();
        // 1. explicit override
        if let Ok(d) = std::env::var("ASTRA_TEST_TMPDIR") {
            let p = PathBuf::from(d);
            if p.exists() || std::fs::create_dir_all(&p).is_ok() {
                bases.push(process_base(p));
            }
        }
        // 2. Cargo-provided target temp root when available.
        if let Ok(d) = std::env::var("CARGO_TARGET_TMPDIR") {
            let p = PathBuf::from(d);
            if p.exists() || std::fs::create_dir_all(&p).is_ok() {
                bases.push(process_base(p));
            }
        }
        // 3. Locate workspace root from crate directory.
        let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        for ancestor in manifest.ancestors().skip(1) {
            if ancestor.join("Cargo.lock").exists() || ancestor.join("Cargo.toml").exists() {
                bases.push(process_base(ancestor.join("target").join("test-tmp")));
                break;
            }
        }
        // 4. Last resort.
        bases.push(process_base(std::env::temp_dir().join("astra-test-tmp")));
        bases
    });

    let mut errors = Vec::new();
    for base in bases {
        if let Err(error) = std::fs::create_dir_all(base) {
            errors.push(format!("{}: create base failed: {error}", base.display()));
            continue;
        }
        for attempt in 0..5 {
            match tempfile::Builder::new()
                .prefix("astra-test-")
                .tempdir_in(base)
            {
                Ok(dir) => return dir,
                Err(error) => {
                    let retryable = error.kind() == std::io::ErrorKind::StorageFull;
                    errors.push(format!(
                        "{}: create temp dir attempt {} failed: {error}",
                        base.display(),
                        attempt + 1
                    ));
                    if retryable {
                        std::thread::sleep(std::time::Duration::from_millis(5));
                        continue;
                    }
                    break;
                }
            }
        }
    }
    panic!(
        "create test temp dir failed in all candidate roots:\n{}",
        errors.join("\n")
    );
}

static ISOLATED_SESSIONS_DIR_LOCK: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

pub(crate) struct IsolatedSessionsGuard {
    // Drop the journal override before releasing the serial lock.
    _journal_guard: astra_services::session_journal::JournalDirGuard,
    _serial_guard: MutexGuard<'static, ()>,
}

pub(crate) fn isolated_sessions_dir() -> (tempfile::TempDir, IsolatedSessionsGuard) {
    let serial_guard = ISOLATED_SESSIONS_DIR_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let tmp = test_temp_dir();
    let sessions = tmp.path().join("sessions");
    std::fs::create_dir_all(&sessions).expect("create isolated sessions root");
    let journal_guard = astra_services::session_journal::JournalDirGuard::new(&sessions);
    let guard = IsolatedSessionsGuard {
        _journal_guard: journal_guard,
        _serial_guard: serial_guard,
    };
    (tmp, guard)
}

// ── Stream Result Fixtures ─────────────────────────────────────────────

pub(crate) fn stub_stream_result(
    full_text: &str,
) -> crate::cli::stream::streaming_types::StreamResult {
    crate::cli::stream::streaming_types::StreamResult {
        full_text: full_text.to_string(),
        ..Default::default()
    }
}

pub(crate) fn stub_stream_result_with_records(
    full_text: &str,
    tool_call_records: Vec<astra_services::session_journal::ToolCallRecord>,
) -> crate::cli::stream::streaming_types::StreamResult {
    crate::cli::stream::streaming_types::StreamResult {
        full_text: full_text.to_string(),
        tool_calls_count: tool_call_records.len() as u32,
        tools_used: tool_call_records
            .iter()
            .map(|record| record.name.clone())
            .collect(),
        tool_call_records,
        ..Default::default()
    }
}

pub(crate) fn heavy_checkpoint_with_runtime_state(
    pipeline_state: serde_json::Value,
    compaction_state: serde_json::Value,
    consecutive_context_window_errors: u32,
) -> astra_pipeline::step_protocol::StepCheckpoint {
    use astra_pipeline::step_protocol::{ExecutionCursor, StepCheckpoint};

    let mut heavy = match StepCheckpoint::heavy(
        "session-turn-1".to_string(),
        "task-1".to_string(),
        "agent-1".to_string(),
        ExecutionCursor::default(),
    ) {
        StepCheckpoint::Heavy(heavy) => *heavy,
        StepCheckpoint::Light(_) => unreachable!("heavy checkpoint constructor returned light"),
    };
    heavy.pipeline_state = Some(pipeline_state);
    heavy.compaction_state = Some(compaction_state);
    heavy.consecutive_context_window_errors = consecutive_context_window_errors;
    StepCheckpoint::Heavy(Box::new(heavy))
}

// ── Async Test Waits ─────────────────────────────────────────────────

pub(crate) async fn wait_until(
    timeout: std::time::Duration,
    interval: std::time::Duration,
    mut condition: impl FnMut() -> bool,
) -> Result<(), ()> {
    let deadline = std::time::Instant::now() + timeout;
    loop {
        if condition() {
            return Ok(());
        }
        if std::time::Instant::now() >= deadline {
            return Err(());
        }
        tokio::time::sleep(interval).await;
    }
}

// ── UI Adapter Fixtures ────────────────────────────────────────────────

#[derive(Default)]
pub(crate) struct TestUi {
    pub(crate) errors: Vec<String>,
    pub(crate) warnings: Vec<String>,
    pub(crate) infos: Vec<String>,
    pub(crate) statuses: Vec<String>,
    pub(crate) restored_inputs: Vec<String>,
    pub(crate) blank_lines: usize,
}

impl crate::cli::ui_adapter::ReplUiAdapter for TestUi {
    fn show_error(&mut self, msg: &str) {
        self.errors.push(msg.to_string());
    }

    fn show_warning(&mut self, msg: &str) {
        self.warnings.push(msg.to_string());
    }

    fn show_info(&mut self, msg: &str) {
        self.infos.push(msg.to_string());
    }

    fn show_status(&mut self, msg: &str) {
        self.statuses.push(msg.to_string());
    }

    fn restore_input(&mut self, text: &str, _session_id: Option<&str>) -> bool {
        self.restored_inputs.push(text.to_string());
        true
    }

    fn blank_line(&mut self) {
        self.blank_lines += 1;
    }
}

// ── Unit tests ─────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::{HomeGuard, isolate_credentials, test_temp_dir};

    // ── HomeGuard ──────────────────────────────────────────────────

    #[test]
    #[serial_test::serial]
    fn home_guard_temp_creates_temp_dir() {
        let guard = HomeGuard::temp();
        let path = guard.path().to_path_buf();
        assert!(path.exists(), "temp home dir must exist");
        assert_eq!(
            std::env::var_os("HOME").as_deref(),
            Some(path.as_os_str()),
            "HOME must be set to temp dir while guard is alive"
        );
        drop(guard);
    }

    #[test]
    #[serial_test::serial]
    fn home_guard_set_redirects_home() {
        let tmp = test_temp_dir();
        let guard = HomeGuard::set(tmp.path());
        assert_eq!(guard.path(), tmp.path(), "guard path must match set path");
        assert_eq!(
            std::env::var_os("HOME").as_deref(),
            Some(tmp.path().as_os_str()),
            "HOME env must be set while guard is alive"
        );
        drop(guard);
    }

    #[test]
    #[serial_test::serial]
    fn home_guard_drop_restores_previous_home() {
        let original = std::env::var_os("HOME");
        {
            let _guard = HomeGuard::temp();
            // HOME is redirected inside the block
            assert_ne!(
                std::env::var_os("HOME"),
                original,
                "HOME must differ while guard is alive"
            );
        }
        // After drop, HOME is restored
        assert_eq!(
            std::env::var_os("HOME"),
            original,
            "HOME must be restored after guard drop"
        );
    }

    #[test]
    #[serial_test::serial]
    fn home_guard_nested_restores_correctly() {
        let original = std::env::var_os("HOME");
        let _outer = HomeGuard::temp();
        let outer_home = std::env::var_os("HOME");
        {
            let _inner = HomeGuard::set("/tmp/nested-test");
            let inner_home = std::env::var_os("HOME");
            assert!(
                inner_home
                    .as_ref()
                    .map(|v| v.to_string_lossy().contains("nested-test"))
                    .unwrap_or(false),
                "inner guard must redirect HOME to nested-test"
            );
        }
        // After inner drops, HOME must be restored to outer's value
        assert_eq!(
            std::env::var_os("HOME"),
            outer_home,
            "HOME must be restored to outer after inner drop"
        );
        drop(_outer);
        assert_eq!(
            std::env::var_os("HOME"),
            original,
            "HOME must be restored to original after outer drop"
        );
    }

    #[test]
    #[serial_test::serial]
    fn home_guard_path_returns_current() {
        let tmp = test_temp_dir();
        let guard = HomeGuard::set(tmp.path());
        assert_eq!(guard.path(), tmp.path());
        drop(guard);
    }

    // ── CredentialsGuard ───────────────────────────────────────────

    #[test]
    fn credentials_guard_is_visible_to_spawned_threads() {
        let _guard = isolate_credentials();
        let store = astra_credentials::CredentialStore::new();
        let path = store.path().clone();

        let spawned_path =
            std::thread::spawn(|| astra_credentials::CredentialStore::new().path().clone())
                .join()
                .expect("spawned credential reader");

        assert_eq!(
            spawned_path, path,
            "spawned threads must observe the active credentials override"
        );
    }

    #[test]
    fn credentials_guard_clears_on_drop() {
        let path_during = {
            let _guard = isolate_credentials();
            let store_during = astra_credentials::CredentialStore::new();
            store_during.path().clone()
        };

        let store_after = astra_credentials::CredentialStore::new();
        assert_ne!(
            store_after.path(),
            &path_during,
            "guard drop must clear the credentials directory override"
        );
    }
}

/// Give a subprocess fresh terminal defaults and an isolated project directory.
pub(crate) fn configure_terminal(
    command: &mut std::process::Command,
    settings: &str,
) -> tempfile::TempDir {
    let root = tempfile::tempdir().expect("terminal config root");
    let config_dir = root.path().join("config");
    std::fs::create_dir(&config_dir).expect("terminal config directory");
    std::fs::write(
        config_dir.join("runtime.toml"),
        format!("[tui]\n{settings}\n"),
    )
    .expect("write terminal config");
    command
        .env("ASTRA_LOCAL_STATE_ROOT", root.path())
        .current_dir(root.path());
    root
}
