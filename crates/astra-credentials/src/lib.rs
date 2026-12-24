use std::{
    collections::HashMap,
    fs::{self, File, OpenOptions},
    io::Write,
    path::PathBuf,
    sync::{Condvar, Mutex, OnceLock},
};

use fs2::FileExt;
use serde::{Deserialize, Serialize};
use thiserror::Error;

pub mod chatgpt;
mod local_model_scope;
mod local_models;
pub mod native;
mod settlement;
#[cfg(windows)]
mod windows;
pub use local_model_scope::LocalModelScope;
pub use local_models::{
    LOCAL_MODELS_FILE_VERSION, LocalChatgptModel, LocalCredentialRef, LocalInferenceProtocol,
    LocalModelConfig, LocalModelConfigError, LocalModelConfigLease, LocalModelConfigStore,
    LocalModelDefinition, LocalSecretStore, ResolvedLocalCredential,
};
pub use settlement::{drain_refreshes, shutdown_refreshes, spawn_refresh};

#[derive(Debug, Error)]
pub enum CredentialError {
    #[error("io error on {path}: {source}")]
    Io {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("json parse error on {path}: {source}")]
    Parse {
        path: PathBuf,
        source: serde_json::Error,
    },
    #[error("json serialize error: {0}")]
    Serialize(#[from] serde_json::Error),
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct CredentialsFile {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_profile: Option<String>,

    #[serde(default)]
    pub profiles: HashMap<String, Profile>,
}

#[derive(Clone, Serialize, Deserialize, Default)]
pub struct Profile {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub username: Option<String>,
    /// Stable server-issued account identity used to scope all local state for
    /// this profile. Usernames are display attributes and must not be used as
    /// an ownership boundary.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refresh_token: Option<String>,
    /// Identifies one login across refreshes; a new login gets a new value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_generation: Option<String>,
    /// A refresh may have consumed the saved token but has not settled.
    #[serde(default, skip_serializing_if = "is_false")]
    pub refresh_pending: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memoria_api_key: Option<String>,
}

impl std::fmt::Debug for Profile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Profile")
            .field("username", &self.username)
            .field("account_id", &self.account_id)
            .field("access_token", &self.access_token.as_ref().map(|_| "***"))
            .field("refresh_token", &self.refresh_token.as_ref().map(|_| "***"))
            .field(
                "auth_generation",
                &self.auth_generation.as_ref().map(|_| "***"),
            )
            .field("refresh_pending", &self.refresh_pending)
            .field("last_session_id", &self.last_session_id)
            .field(
                "memoria_api_key",
                &self.memoria_api_key.as_ref().map(|_| "***"),
            )
            .finish()
    }
}

fn is_false(value: &bool) -> bool {
    !value
}

/// Derive the stable local artifact owner for one CLI credential profile.
///
/// The server-issued account id is part of the namespace so two profiles with
/// the same display name cannot share local session state after an account
/// transition. `None` is reserved for authentication bootstrap before the
/// server has issued an account identity.
pub fn local_profile_owner_id(
    profile_name: &str,
    account_id: Option<&str>,
) -> Result<String, String> {
    use sha2::{Digest, Sha256};

    let profile_name = profile_name.trim();
    if profile_name.is_empty() {
        return Err("CLI profile name must not be empty".to_string());
    }
    let account_id = account_id.map(str::trim);
    if account_id.is_some_and(str::is_empty) {
        return Err("CLI profile account_id must not be empty".to_string());
    }
    let mut hasher = Sha256::new();
    hasher.update(b"astra-cli-local-owner-v1\0profile\0");
    hasher.update(profile_name.as_bytes());
    hasher.update(b"\0account\0");
    hasher.update(account_id.unwrap_or("anonymous").as_bytes());
    Ok(format!("cli-profile-v1:{:x}", hasher.finalize()))
}

pub struct CredentialStore {
    path: PathBuf,
}

/// Holds the credential store's shared lock through a local decision.
/// Release before waiting for acknowledgements or doing network I/O.
#[derive(Debug)]
pub struct CredentialReadLease {
    _lock: File,
}

impl CredentialStore {
    pub fn new() -> Self {
        Self {
            path: default_path(),
        }
    }

    pub fn with_path(path: PathBuf) -> Self {
        Self { path }
    }

    pub fn path(&self) -> &PathBuf {
        &self.path
    }

    /// Resolve active profile name.
    /// Priority: cli_override > ASTRA_PROFILE env > file current_profile > "default"
    pub fn resolve_profile_name(cli_override: Option<&str>, file_current: Option<&str>) -> String {
        Self::resolve_profile_name_with_default(cli_override, file_current, "default")
    }

    /// Resolve active profile name with a caller-specific legacy default.
    /// Priority: cli_override > ASTRA_PROFILE env > file current_profile > fallback_default.
    pub fn resolve_profile_name_with_default(
        cli_override: Option<&str>,
        file_current: Option<&str>,
        fallback_default: &str,
    ) -> String {
        if let Some(name) = cli_override {
            return name.to_string();
        }
        if let Ok(env_val) = std::env::var("ASTRA_PROFILE")
            && !env_val.is_empty()
        {
            return env_val;
        }
        if let Some(name) = file_current {
            return name.to_string();
        }
        fallback_default.to_string()
    }

    /// Load credentials with a shared (read) lock.
    ///
    /// Returns `CredentialsFile::default()` without creating the sibling `.lock`
    /// file when the credentials file does not yet exist — pure readers must not
    /// litter the credentials directory on first run.
    pub fn load(&self) -> Result<CredentialsFile, CredentialError> {
        self.load_with_lock(false).map(|(file, _)| file)
    }

    /// Load credentials without waiting for another process's file lock.
    /// Lock contention is returned as an I/O `WouldBlock` error.
    pub fn try_load(&self) -> Result<CredentialsFile, CredentialError> {
        self.try_load_leased().map(|(file, _)| file)
    }

    /// An absent file has no lease and cannot authorize an operation.
    pub fn try_load_leased(
        &self,
    ) -> Result<(CredentialsFile, Option<CredentialReadLease>), CredentialError> {
        self.load_with_lock(true)
    }

    fn load_with_lock(
        &self,
        nonblocking: bool,
    ) -> Result<(CredentialsFile, Option<CredentialReadLease>), CredentialError> {
        if !self.path.exists() {
            return Ok((CredentialsFile::default(), None));
        }
        let lease = self
            .lock_for_read_if_possible(nonblocking)?
            .map(|file| CredentialReadLease { _lock: file });
        let content = read_private_file(&self.path).map_err(|e| CredentialError::Io {
            path: self.path.clone(),
            source: e,
        })?;
        if content.trim().is_empty() {
            return Ok((CredentialsFile::default(), None));
        }
        let file = serde_json::from_str(&content).map_err(|e| CredentialError::Parse {
            path: self.path.clone(),
            source: e,
        })?;
        Ok((file, lease))
    }

    fn lock_for_read_if_possible(
        &self,
        nonblocking: bool,
    ) -> Result<Option<File>, CredentialError> {
        if let Some(parent) = self.path.parent()
            && !parent.exists()
        {
            return Ok(None);
        }
        let lock_path = self.path.with_extension("json.lock");
        let lock_file = open_lock_file(&lock_path)?;
        let lock = if nonblocking {
            FileExt::try_lock_shared(&lock_file)
        } else {
            FileExt::lock_shared(&lock_file)
        };
        lock.map_err(|e| CredentialError::Io {
            path: lock_path.clone(),
            source: normalize_lock_error(e, nonblocking),
        })?;
        Ok(Some(lock_file))
    }

    /// Acquire exclusive lock, read current state, apply mutator, write back atomically.
    pub fn mutate<F, R>(&self, f: F) -> Result<R, CredentialError>
    where
        F: FnOnce(&mut CredentialsFile) -> R,
    {
        self.mutate_inner(false, false, f).map(|(result, _)| result)
    }

    /// A refresh intent must be durable before its single-use token is sent.
    /// The bool reports directory durability after the rename became visible.
    pub fn try_mutate_durable<F, R>(&self, f: F) -> Result<(R, bool), CredentialError>
    where
        F: FnOnce(&mut CredentialsFile) -> R,
    {
        self.mutate_inner(true, true, f)
    }

    /// Settlement may wait for the existing file writer after a request starts.
    pub fn mutate_durable<F, R>(&self, f: F) -> Result<(R, bool), CredentialError>
    where
        F: FnOnce(&mut CredentialsFile) -> R,
    {
        self.mutate_inner(false, true, f)
    }

    fn mutate_inner<F, R>(
        &self,
        nonblocking: bool,
        durable: bool,
        f: F,
    ) -> Result<(R, bool), CredentialError>
    where
        F: FnOnce(&mut CredentialsFile) -> R,
    {
        if let Some(parent) = self.path.parent() {
            fs::create_dir_all(parent).map_err(|e| CredentialError::Io {
                path: parent.to_path_buf(),
                source: e,
            })?;
        }

        // Use a separate .lock file so that rename-based atomicity doesn't
        // invalidate the lock fd (renaming the data file would leave the old
        // fd pointing at the unlinked inode).
        let lock_path = self.path.with_extension("json.lock");
        let lock_file = open_lock_file(&lock_path)?;

        let locked = if nonblocking {
            FileExt::try_lock_exclusive(&lock_file)
        } else {
            FileExt::lock_exclusive(&lock_file)
        };
        locked.map_err(|e| CredentialError::Io {
            path: lock_path.clone(),
            source: normalize_lock_error(e, nonblocking),
        })?;

        // Read current data from the actual credentials file
        let mut data: CredentialsFile = if self.path.exists() {
            let content = read_private_file(&self.path).map_err(|e| CredentialError::Io {
                path: self.path.clone(),
                source: e,
            })?;
            if content.trim().is_empty() {
                CredentialsFile::default()
            } else {
                serde_json::from_str(&content).map_err(|e| CredentialError::Parse {
                    path: self.path.clone(),
                    source: e,
                })?
            }
        } else {
            CredentialsFile::default()
        };

        let result = f(&mut data);

        let body = serde_json::to_string_pretty(&data)?;

        // Write to tmp file then rename for atomicity. On any failure between
        // creating the tmp file and the successful rename we best-effort remove
        // the tmp — a stale `.tmp` would otherwise leave sensitive bytes behind
        // (mode 0o600, but still) across process restarts.
        #[cfg(not(windows))]
        let tmp_path = self.path.with_extension("json.tmp");
        #[cfg(windows)]
        let tmp_path = self
            .path
            .with_extension(format!("{}.json.tmp", uuid::Uuid::new_v4()));
        if let Err(e) = write_private_file(&tmp_path, &body) {
            let _ = fs::remove_file(&tmp_path);
            return Err(e);
        }

        #[cfg(not(windows))]
        let publish = fs::rename(&tmp_path, &self.path);
        #[cfg(windows)]
        let publish = windows::replace_file(&tmp_path, &self.path);
        if let Err(e) = publish {
            let _ = fs::remove_file(&tmp_path);
            return Err(CredentialError::Io {
                path: self.path.clone(),
                source: e,
            });
        }

        // lock released when `lock_file` drops
        // On Windows replace_file has already completed the write-through move.
        let directory_synced = cfg!(windows)
            || !durable
            || self
                .path
                .parent()
                .is_some_and(|parent| File::open(parent).and_then(|dir| dir.sync_all()).is_ok());
        Ok((result, directory_synced))
    }

    /// Serialize rotation of one profile across processes without holding
    /// the credential-file transaction lock over a network request.
    pub fn try_lock_refresh(&self, profile: &str) -> Result<Option<File>, CredentialError> {
        use sha2::{Digest, Sha256};
        let key = format!("{:x}", Sha256::digest(profile.as_bytes()));
        let lock_path = self.path.with_extension(format!("json.refresh-{key}.lock"));
        let file = open_lock_file(&lock_path)?;
        match FileExt::try_lock_exclusive(&file) {
            Ok(()) => Ok(Some(file)),
            Err(source) if lock_is_contended(&source) => Ok(None),
            Err(source) => Err(CredentialError::Io {
                path: lock_path,
                source,
            }),
        }
    }
}

impl Default for CredentialStore {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(not(windows))]
fn read_private_file(path: &std::path::Path) -> std::io::Result<String> {
    fs::read_to_string(path)
}

#[cfg(windows)]
fn read_private_file(path: &std::path::Path) -> std::io::Result<String> {
    use std::io::Read;
    let mut contents = String::new();
    windows::open_private_file(path, false)?.read_to_string(&mut contents)?;
    Ok(contents)
}

fn lock_is_contended(error: &std::io::Error) -> bool {
    error.kind() == std::io::ErrorKind::WouldBlock
        || error
            .raw_os_error()
            .zip(fs2::lock_contended_error().raw_os_error())
            .is_some_and(|(actual, expected)| actual == expected)
}

fn normalize_lock_error(error: std::io::Error, nonblocking: bool) -> std::io::Error {
    if nonblocking && lock_is_contended(&error) {
        std::io::Error::new(std::io::ErrorKind::WouldBlock, error)
    } else {
        error
    }
}

fn open_lock_file(path: &PathBuf) -> Result<File, CredentialError> {
    OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)
        .map_err(|e| CredentialError::Io {
            path: path.clone(),
            source: e,
        })
}

fn write_private_file(path: &PathBuf, body: &str) -> Result<(), CredentialError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(path)
            .map_err(|e| CredentialError::Io {
                path: path.clone(),
                source: e,
            })?;
        file.write_all(body.as_bytes())
            .map_err(|e| CredentialError::Io {
                path: path.clone(),
                source: e,
            })?;
        file.sync_all().map_err(|e| CredentialError::Io {
            path: path.clone(),
            source: e,
        })?;
        Ok(())
    }
    #[cfg(not(unix))]
    {
        #[cfg(windows)]
        let file = windows::create_private_file(path);
        #[cfg(not(windows))]
        let file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(path);
        let mut file = file.map_err(|e| CredentialError::Io {
            path: path.clone(),
            source: e,
        })?;
        file.write_all(body.as_bytes())
            .map_err(|e| CredentialError::Io {
                path: path.clone(),
                source: e,
            })?;
        file.sync_all().map_err(|e| CredentialError::Io {
            path: path.clone(),
            source: e,
        })?;
        Ok(())
    }
}

/// Process-wide credentials directory override for test isolation.
///
/// This replaces the `ASTRA_CLI_CREDENTIALS_DIR` env var approach, which is
/// fundamentally broken for parallel tests: env vars are process-global and
/// mutating them is unsafe when any other thread can read the environment.
///
/// The override is intentionally process-wide, not thread-local. Credential
/// reads in tests can happen on tokio worker threads, `spawn_blocking` threads,
/// or ordinary spawned threads. A single in-process override keeps those reads
/// pointed at the same temp directory while serializing tests that rely on the
/// default credentials path.
mod test_override {
    use super::{Condvar, Mutex, OnceLock, PathBuf};
    use std::time::Duration;

    struct OverrideState {
        active: Mutex<bool>,
        available: Condvar,
        dir: Mutex<Option<PathBuf>>,
    }

    fn state() -> &'static OverrideState {
        static STATE: OnceLock<OverrideState> = OnceLock::new();
        STATE.get_or_init(|| OverrideState {
            active: Mutex::new(false),
            available: Condvar::new(),
            dir: Mutex::new(None),
        })
    }

    fn lock_or_recover<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
        mutex
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Set a process-wide credentials directory override for tests.
    ///
    /// This call blocks while another credentials override is active, so tests
    /// that depend on `CredentialStore::new()` get isolation without mutating
    /// process environment variables.
    pub fn set_test_credentials_dir(path: PathBuf) -> CredentialsDirOverrideGuard {
        let state = state();
        let mut guard = CredentialsDirOverrideGuard { active: false };
        let mut active = lock_or_recover(&state.active);
        while *active {
            let (held, timeout) = state
                .available
                .wait_timeout(active, Duration::from_secs(5))
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if timeout.timed_out() && *held {
                panic!(
                    "CredentialsDirOverrideGuard: timed out after 5s waiting for prior guard to drop. \
                     This indicates a leaked guard (Drop not called, likely due to a panic in a test)."
                );
            }
            active = held;
        }
        // Mark the returned guard as responsible for cleanup before publishing
        // any process-wide state. If this function ever unwinds below, Drop
        // restores both the directory and active flag.
        guard.active = true;
        *lock_or_recover(&state.dir) = Some(path);
        *active = true;
        drop(active);
        guard
    }

    pub fn get_test_credentials_dir() -> Option<PathBuf> {
        lock_or_recover(&state().dir).clone()
    }

    pub struct CredentialsDirOverrideGuard {
        active: bool,
    }

    impl Drop for CredentialsDirOverrideGuard {
        fn drop(&mut self) {
            if !self.active {
                return;
            }
            let state = state();
            *lock_or_recover(&state.dir) = None;
            let mut active = lock_or_recover(&state.active);
            *active = false;
            state.available.notify_one();
        }
    }
}

pub use test_override::CredentialsDirOverrideGuard;
pub use test_override::set_test_credentials_dir;

fn default_path() -> PathBuf {
    if let Some(dir) = test_override::get_test_credentials_dir() {
        return dir.join("credentials.json");
    }

    if let Ok(dir) = std::env::var("ASTRA_CLI_CREDENTIALS_DIR") {
        return PathBuf::from(dir).join("credentials.json");
    }
    dirs::home_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join(".astra")
        .join("credentials.json")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Mutex as TestMutex, MutexGuard as TestMutexGuard};
    use tempfile::TempDir;

    static TEST_CREDENTIALS_OVERRIDE_LOCK: TestMutex<()> = TestMutex::new(());

    fn store_in(dir: &TempDir) -> CredentialStore {
        CredentialStore::with_path(dir.path().join("credentials.json"))
    }

    #[test]
    fn local_profile_owner_identity_is_stable_and_account_bound() {
        let first = local_profile_owner_id("profile-a", Some("account-1")).unwrap();
        assert_eq!(
            first,
            local_profile_owner_id("profile-a", Some("account-1")).unwrap()
        );
        assert_ne!(
            first,
            local_profile_owner_id("profile-a", Some("account-2")).unwrap()
        );
        assert_ne!(
            first,
            local_profile_owner_id("profile-b", Some("account-1")).unwrap()
        );
        assert!(local_profile_owner_id(" ", Some("account-1")).is_err());
        assert!(local_profile_owner_id("profile-a", Some(" ")).is_err());
    }

    fn default_path_without_test_override() -> PathBuf {
        if let Ok(dir) = std::env::var("ASTRA_CLI_CREDENTIALS_DIR") {
            return PathBuf::from(dir).join("credentials.json");
        }
        dirs::home_dir()
            .unwrap_or_else(|| PathBuf::from("."))
            .join(".astra")
            .join("credentials.json")
    }

    fn lock_test_credentials_override() -> TestMutexGuard<'static, ()> {
        TEST_CREDENTIALS_OVERRIDE_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    #[test]
    fn load_missing_file_returns_default() {
        let dir = TempDir::new().unwrap();
        let store = store_in(&dir);
        let creds = store.load().unwrap();
        assert!(creds.profiles.is_empty());
    }

    #[test]
    fn profile_read_lease_keeps_the_selected_profile_stable_until_drop() {
        let dir = TempDir::new().unwrap();
        let store = store_in(&dir);
        assert!(store.try_load_leased().unwrap().1.is_none());
        store
            .mutate(|data| data.current_profile = Some("first".into()))
            .unwrap();
        let (data, lease) = store.try_load_leased().unwrap();
        assert_eq!(data.current_profile.as_deref(), Some("first"));
        let lease = lease.expect("reading a populated profile must retain the lock");
        assert!(matches!(
            store.try_mutate_durable(|_| panic!("a writer acquired the leased profile")),
            Err(CredentialError::Io { source, .. })
                if source.kind() == std::io::ErrorKind::WouldBlock
        ));
        drop(lease);
        store
            .try_mutate_durable(|data| data.current_profile = Some("second".into()))
            .unwrap();
        assert_eq!(
            store.load().unwrap().current_profile.as_deref(),
            Some("second")
        );
    }

    #[test]
    fn nonblocking_operations_report_real_file_lock_contention() {
        let dir = TempDir::new().unwrap();
        let store = store_in(&dir);
        store.mutate(|_| ()).unwrap();
        let file = open_lock_file(&store.path().with_extension("json.lock")).unwrap();
        FileExt::lock_exclusive(&file).unwrap();
        for result in [
            store.try_load().map(|_| ()),
            store.try_mutate_durable(|_| ()).map(|_| ()),
        ] {
            assert!(matches!(
                result,
                Err(CredentialError::Io { source, .. })
                    if source.kind() == std::io::ErrorKind::WouldBlock
            ));
        }
        drop(file);
        assert!(store.try_load().is_ok());

        let refresh = store.try_lock_refresh("profile").unwrap().unwrap();
        assert!(store.try_lock_refresh("profile").unwrap().is_none());
        drop(refresh);
        assert!(store.try_lock_refresh("profile").unwrap().is_some());
    }

    #[test]
    fn mutate_creates_file_and_roundtrips() {
        let dir = TempDir::new().unwrap();
        let store = store_in(&dir);

        store
            .mutate(|data| {
                data.profiles.insert(
                    "test".to_string(),
                    Profile {
                        username: Some("alice".to_string()),
                        access_token: Some("tok123".to_string()),
                        ..Default::default()
                    },
                );
            })
            .unwrap();

        let loaded = store.load().unwrap();
        assert_eq!(loaded.profiles["test"].username.as_deref(), Some("alice"));
        assert_eq!(
            loaded.profiles["test"].access_token.as_deref(),
            Some("tok123")
        );
    }

    #[test]
    fn mutate_is_atomic_under_contention() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("credentials.json");

        let handles: Vec<_> = (0..10)
            .map(|i| {
                let p = path.clone();
                std::thread::spawn(move || {
                    let store = CredentialStore::with_path(p);
                    store
                        .mutate(|data| {
                            let entry = data.profiles.entry("shared".to_string()).or_default();
                            let current: i32 = entry
                                .username
                                .as_deref()
                                .and_then(|s| s.parse().ok())
                                .unwrap_or(0);
                            entry.username = Some((current + 1).to_string());
                            // Simulate some work
                            std::thread::sleep(std::time::Duration::from_millis(i));
                        })
                        .unwrap();
                })
            })
            .collect();

        for h in handles {
            h.join().unwrap();
        }

        let store = CredentialStore::with_path(path);
        let data = store.load().unwrap();
        let final_val: i32 = data.profiles["shared"]
            .username
            .as_deref()
            .unwrap()
            .parse()
            .unwrap();
        assert_eq!(final_val, 10);
    }

    #[test]
    fn resolve_profile_name_priority_and_legacy_fallback() {
        // cli_override wins
        assert_eq!(
            CredentialStore::resolve_profile_name(Some("staging"), Some("prod")),
            "staging"
        );

        // env var wins over file current_profile
        temp_env::with_var("ASTRA_PROFILE", Some("from_env"), || {
            assert_eq!(
                CredentialStore::resolve_profile_name(None, Some("prod")),
                "from_env"
            );
        });

        // file current_profile fallback
        temp_env::with_var("ASTRA_PROFILE", None::<&str>, || {
            assert_eq!(
                CredentialStore::resolve_profile_name(None, Some("prod")),
                "prod"
            );
        });

        // default fallback
        temp_env::with_var("ASTRA_PROFILE", None::<&str>, || {
            assert_eq!(CredentialStore::resolve_profile_name(None, None), "default");
        });

        // Legacy admin default
        temp_env::with_var("ASTRA_PROFILE", None::<&str>, || {
            assert_eq!(
                CredentialStore::resolve_profile_name_with_default(None, None, "admin"),
                "admin"
            );
        });
        temp_env::with_var("ASTRA_PROFILE", Some("from-env"), || {
            assert_eq!(
                CredentialStore::resolve_profile_name_with_default(None, None, "admin"),
                "from-env"
            );
        });
    }

    #[test]
    fn invalid_json_returns_parse_error() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("credentials.json");
        write_private_file(&path, "{not-json").unwrap();
        let store = CredentialStore::with_path(path.clone());

        let err = store.load().unwrap_err();

        assert!(matches!(err, CredentialError::Parse { path: p, .. } if p == path));
    }

    #[test]
    fn current_profile_roundtrips() {
        let dir = TempDir::new().unwrap();
        let store = store_in(&dir);

        store
            .mutate(|d| {
                d.current_profile = Some("staging".to_string());
                d.profiles.insert("staging".to_string(), Profile::default());
            })
            .unwrap();

        let loaded = store.load().unwrap();
        assert_eq!(loaded.current_profile.as_deref(), Some("staging"));
    }

    #[test]
    fn file_permissions_are_restricted_0600() {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let dir = TempDir::new().unwrap();

            // CredentialStore creates restricted files
            let store = store_in(&dir);
            store.mutate(|_| {}).unwrap();
            let meta = fs::metadata(store.path()).unwrap();
            assert_eq!(meta.permissions().mode() & 0o777, 0o600);

            // Private tmp writer also creates restricted files
            let tmp = dir.path().join("credentials.json.tmp");
            write_private_file(&tmp, "secret-token").unwrap();
            let meta = fs::metadata(&tmp).unwrap();
            assert_eq!(meta.permissions().mode() & 0o777, 0o600);
            assert_eq!(fs::read_to_string(&tmp).unwrap(), "secret-token");
        }
    }

    #[test]
    fn test_credentials_dir_override_applies_without_waiting() {
        let _lock = lock_test_credentials_override();
        let dir = TempDir::new().unwrap();
        let _guard = set_test_credentials_dir(dir.path().to_path_buf());

        assert_eq!(default_path(), dir.path().join("credentials.json"));
    }

    #[test]
    fn test_credentials_dir_override_restores_default_path_on_drop() {
        let _lock = lock_test_credentials_override();
        let expected_default = default_path_without_test_override();
        let dir = TempDir::new().unwrap();

        {
            let _guard = set_test_credentials_dir(dir.path().to_path_buf());
            assert_eq!(default_path(), dir.path().join("credentials.json"));
        }

        assert_eq!(
            default_path(),
            expected_default,
            "dropping the test credentials guard must restore default path resolution"
        );
    }
}

pub mod native_device;
