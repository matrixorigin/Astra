//! Workspace coordination and bounded observations.
//!
//! A before/after comparison can detect a difference, but cannot identify its
//! writer. Ordinary commands therefore report their own outcome; bounded
//! comparisons are used only for explicitly requested workspace verification.

mod git;
pub use git::{GitWorkspaceObservationError, observe_git_worktree_revision};

use std::collections::{HashMap, hash_map::DefaultHasher};
use std::fs;
use std::hash::{Hash, Hasher};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Component, Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, OnceLock, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use tokio_util::sync::CancellationToken;

use sha2::{Digest, Sha256};

const MAX_MANIFEST_ENTRIES: usize = 16_384;
const MAX_STATUS_CONTENT_BYTES: usize = 32 * 1024 * 1024;
const MAX_STATUS_OUTPUT_BYTES: usize = 2 * 1024 * 1024;
const MAX_STATUS_ENTRIES: usize = 8_192;
// Ignored build/output directories are useful deliverables, but expanding a
// whole cache would make every Bash call expensive.  Scan a small bounded
// tree; larger caches intentionally become Unknown rather than being treated
// as unchanged.
const MAX_IGNORED_ENTRIES: usize = 2_048;
const MAX_IGNORED_CONTENT_BYTES: usize = 8 * 1024 * 1024;
const FINGERPRINT_PROBE_TIMEOUT: Duration = Duration::from_secs(2);
#[cfg(target_os = "linux")]
const MAX_ACTIVE_GENERATION_WATCH_PATHS: usize = 16_384;
#[cfg(target_os = "linux")]
const GENERATION_WATCH_CONTROL_TIMEOUT: Duration = Duration::from_secs(2);

#[cfg(unix)]
const TRUSTED_GIT_PATH: &str = "/usr/bin:/bin";
#[cfg(windows)]
const TRUSTED_GIT_PATH: &str = r"C:\Windows\System32";

fn is_executor_owned_fingerprint_path(path: &Path) -> bool {
    matches!(path.components().next(), Some(Component::Normal(name))
        if name == ".astra")
}

/// Metadata keys carried in a `ToolResult` and projected into the lossless
/// `ToolCallRecord`.  The scope value is intentionally explicit so a future
/// executor cannot accidentally turn an external/scratch observation into a
/// bound-workspace completion receipt.
pub const OBSERVED_FIELD: &str = "workspace_mutation_observed";
pub const SCOPE_FIELD: &str = "workspace_mutation_scope";
pub const RECEIPT_FIELD: &str = "workspace_mutation_receipt";
/// A direct typed writer committed inside the bound workspace, but later
/// workspace attribution is unavailable. This is not a mutation or observer
/// receipt and must never be used to certify current file contents.
pub const WRITER_APPLIED_BOUND_FIELD: &str = "workspace_writer_applied_bound";
pub const OWNERSHIP_FIELD: &str = "workspace_mutation_ownership";
pub const BOUND_WORKSPACE_SCOPE: &str = "bound_workspace";
pub const INVOCATION_CGROUP_OWNERSHIP: &str = "invocation_cgroup";
pub const INVOCATION_SUPERVISOR_OWNERSHIP: &str = "invocation_supervisor";
pub const FOREGROUND_PROCESS_GROUP_OWNERSHIP: &str = "foreground_process_group";
/// Ownership marker for structured workspace tools (for example write_file
/// and str_replace).  Unlike a shell fingerprint this fact is produced by
/// the executor that owns the workspace binding, so a server must not
/// re-resolve the target path against its own filesystem.
pub const TYPED_WORKSPACE_TOOL_OWNERSHIP: &str = "typed_workspace_tool";
pub const TYPED_MULTI_PATH_WRITER_OWNERSHIP: &str = "typed_multi_path_writer";
pub const TYPED_WORKSPACE_OBSERVER_OWNERSHIP: &str = "typed_workspace_observer";
/// Owner-internal marker set only when a complete-state typed writer proved
/// that its requested target bytes already existed.  The marker is not a
/// portable receipt by itself; the workspace-owning execution boundary must
/// bind it to the invocation target before transport.
pub const DESIRED_STATE_CONVERGED_FIELD: &str = "workspace_desired_state_converged";
const DESIRED_STATE_CONVERGENCE_MARKER_SCHEMA: &str =
    "workspace_desired_state_convergence_marker.v1";
static DESIRED_STATE_MARKER_REGISTRY: OnceLock<
    std::sync::Mutex<HashMap<String, (WorkspaceFileStateIdentity, WorkspaceFileStateIdentity)>>,
> = OnceLock::new();
const MAX_LIVE_DESIRED_STATE_MARKERS: usize = 4096;
pub const OBSERVATION_RECEIPT_FIELD: &str = "workspace_observation_receipt";
pub const OBSERVATION_SCOPE_FIELD: &str = "workspace_observation_scope";
static WRITER_EPOCHS: OnceLock<
    std::sync::Mutex<
        std::collections::HashMap<std::path::PathBuf, std::sync::Weak<WriterEpochState>>,
    >,
> = OnceLock::new();

/// Quarantined roots deliberately keep their state alive after the last
/// ordinary writer/fingerprint handle is dropped.  A weak-only registry would
/// silently recreate a clean state on the next call and undo the fail-closed
/// guarantee.  The map is limited to roots that actually became uncertain;
/// normal workspaces retain the existing weak lifecycle.
static QUARANTINED_WRITER_STATES: OnceLock<
    std::sync::Mutex<std::collections::HashMap<std::path::PathBuf, Arc<WriterEpochState>>>,
> = OnceLock::new();

fn recover_mutex<T>(mutex: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    match mutex.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

#[derive(Debug, Default)]
struct WriterEpochState {
    epoch: std::sync::atomic::AtomicU64,
    active: std::sync::atomic::AtomicUsize,
    /// Set when an invocation ended without a provable ownership boundary.
    /// A later fingerprint must not turn an un-attributed descendant write
    /// into a positive receipt.  This is deliberately sticky for the bound
    /// workspace: clearing it implicitly would recreate the same race.
    quarantined: std::sync::atomic::AtomicBool,
    /// Stronger terminal fact: the executor positively failed to settle the
    /// invocation's descendants. Attribution quarantine alone only prevents
    /// future receipts; it must not turn every foreground-process-group call
    /// into an incomplete user task.
    ownership_unsettled: std::sync::atomic::AtomicBool,
}

/// A writer that cannot take the ordinary non-reentrant observation mutex
/// (notably `run_script`, whose RPC can recursively invoke file tools) still
/// participates in attribution.  Fingerprints include this epoch, so any
/// Bash pre/post window that overlaps such a writer fails closed instead of
/// assigning its delta to Bash.
pub struct WorkspaceWriterGuard {
    state: Arc<WriterEpochState>,
    lease: WorkspaceObservationLease,
}

impl WorkspaceWriterGuard {
    /// Persist uncertainty for every workspace admitted to this writer.
    pub fn mark_unsettled(&self) {
        self.lease.mark_unsettled();
    }

    /// A top-level opaque writer may only publish owner facts while the
    /// stable namespace and the bound workspace still name the generation
    /// admitted before execution.
    pub fn coordination_integrity_valid(&self) -> bool {
        self.lease.coordination_integrity_valid()
    }

    /// Whether this writer can publish durable workspace evidence. A clean
    /// coordination generation is not enough after attribution was
    /// quarantined: later writers may run under the lock, but cannot claim
    /// changes that may include an escaped earlier descendant.
    pub fn receipt_authority_valid(&self) -> bool {
        self.lease.receipt_authority_valid()
    }

    /// Backwards-compatible spelling for callers that use integrity as a
    /// receipt gate. Coordination-only checks should call
    /// `coordination_integrity_valid` explicitly.
    pub fn integrity_valid(&self) -> bool {
        self.receipt_authority_valid()
    }
}

impl Drop for WorkspaceWriterGuard {
    fn drop(&mut self) {
        // A nested operation can discover an unsettled owner while its
        // caller is being dropped. Carry that uncertainty to every workspace
        // admitted to this writer before releasing its lease.
        if self
            .state
            .ownership_unsettled
            .load(std::sync::atomic::Ordering::Acquire)
        {
            self.lease.mark_unsettled();
        }
        self.state
            .active
            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
        self.state
            .epoch
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
    }
}

fn writer_epoch_state(workspace_root: &Path) -> Option<Arc<WriterEpochState>> {
    let canonical_key = workspace_root.canonicalize().ok();
    let lexical_key = workspace_lexical_key(workspace_root)?;
    let mut lookup_keys = Vec::with_capacity(2);
    if let Some(key) = canonical_key.clone() {
        lookup_keys.push(key);
    }
    if !lookup_keys.iter().any(|key| key == &lexical_key) {
        lookup_keys.push(lexical_key.clone());
    }
    let quarantine_map =
        QUARANTINED_WRITER_STATES.get_or_init(|| std::sync::Mutex::new(Default::default()));
    let map = recover_mutex(quarantine_map);
    if let Some(state) = lookup_keys.iter().find_map(|key| map.get(key).cloned()) {
        hydrate_persistent_ownership_quarantine(&state, &lookup_keys);
        return Some(state);
    }
    let epochs = WRITER_EPOCHS.get_or_init(|| std::sync::Mutex::new(Default::default()));
    let mut map = recover_mutex(epochs);
    map.retain(|_, weak| weak.strong_count() > 0);
    if let Some(state) = lookup_keys
        .iter()
        .find_map(|key| map.get(key).and_then(std::sync::Weak::upgrade))
    {
        hydrate_persistent_ownership_quarantine(&state, &lookup_keys);
        return Some(state);
    }
    let state = Arc::new(WriterEpochState::default());
    let weak = Arc::downgrade(&state);
    for key in &lookup_keys {
        map.insert(key.clone(), weak.clone());
    }
    // A previous process may have left an unresolved descendant behind. The
    // persistent marker is the cross-process part of the same sticky fence;
    // hydrate it before any fingerprint or lease caller can observe a clean
    // in-process state.
    hydrate_persistent_ownership_quarantine(&state, &lookup_keys);
    Some(state)
}

fn ownership_unsettled_marker_path(key: &Path) -> Option<PathBuf> {
    let root = stable_coordination_root()?;
    let digest = coordination_key_digest(key);
    Some(root.join(format!(".astra-workspace-{digest}-observation.unsettled")))
}

fn ownership_unsettled_marker_exists(key: &Path) -> bool {
    let Some(path) = ownership_unsettled_marker_path(key) else {
        return true;
    };
    match fs::symlink_metadata(&path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Ok(metadata) if metadata.is_dir() => {
            let Ok(entries) = fs::read_dir(path) else {
                return true;
            };
            let mut cleared = false;
            let digest = coordination_key_digest(key);
            for entry in entries {
                match entry {
                    Ok(entry) if entry.file_name() == ".cleared" => cleared = true,
                    Ok(entry) if cleared_alias_incident(&entry, &digest) => {
                        // Keep an empty alias marker distinguishable from a
                        // partially created fence after pruning its last entry.
                        let completion = entry.path().with_file_name(".cleared");
                        let marked = match fs::OpenOptions::new()
                            .write(true)
                            .create_new(true)
                            .open(completion)
                        {
                            Ok(_) => true,
                            Err(error) => error.kind() == std::io::ErrorKind::AlreadyExists,
                        };
                        if marked {
                            let _ = fs::remove_file(entry.path());
                        }
                        cleared = true;
                    }
                    _ => return true,
                }
            }
            !cleared
        }
        _ => true,
    }
}

/// Aliases share the incident file, so only confirmation of this exact
/// incident can make an alias inactive, even if a marker directory is replaced.
fn cleared_alias_incident(entry: &fs::DirEntry, own_digest: &str) -> bool {
    if !entry.file_type().is_ok_and(|kind| kind.is_file()) {
        return false;
    }
    let filename = entry.file_name();
    let Some(filename) = filename.to_str() else {
        return false;
    };
    let Some((canonical_digest, _)) = incident_identity(filename) else {
        return false;
    };
    if canonical_digest == own_digest {
        return false;
    }
    read_incident(&entry.path()).is_ok_and(|state| state == b'C')
}

fn incident_identity(name: &str) -> Option<(&str, u32)> {
    let (digest, rest) = name.split_once('_')?;
    let (owner, id) = rest.split_once('_')?;
    if digest.len() != 64
        || !digest.bytes().all(|byte| byte.is_ascii_hexdigit())
        || uuid::Uuid::parse_str(id).is_err()
    {
        return None;
    }
    Some((digest, owner.parse().ok()?))
}

fn open_incident(path: &Path, write: bool) -> std::io::Result<(fs::File, u8)> {
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "invalid workspace incident",
            )
        })?;
    let (_, owner) = incident_identity(name).ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "invalid workspace incident",
        )
    })?;
    let mut options = fs::OpenOptions::new();
    options.read(true).write(write);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let mut file = options.open(path)?;
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.len() != name.len() as u64 + 1 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "invalid workspace incident",
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if metadata.mode() & 0o022 != 0
            || metadata.uid() != owner
            || (write && metadata.uid() != unsafe { libc::geteuid() })
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "workspace incident is not owned by this user",
            ));
        }
    }
    #[cfg(not(unix))]
    let _ = owner;
    let mut contents = vec![0; name.len() + 1];
    file.read_exact(&mut contents)?;
    if !matches!(contents[0], b'U' | b'C') || &contents[1..] != name.as_bytes() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "workspace incident identity does not match",
        ));
    }
    Ok((file, contents[0]))
}

fn read_incident(path: &Path) -> std::io::Result<u8> {
    open_incident(path, false).map(|(_, state)| state)
}

fn hydrate_persistent_ownership_quarantine(state: &Arc<WriterEpochState>, keys: &[PathBuf]) {
    if keys
        .iter()
        .any(|key| ownership_unsettled_marker_exists(key))
    {
        state
            .quarantined
            .store(true, std::sync::atomic::Ordering::Release);
        state
            .ownership_unsettled
            .store(true, std::sync::atomic::Ordering::Release);
    }
}

/// Each unsettled owner publishes its own incident so that an older
/// confirmation cannot erase a later one from another process.
fn persist_ownership_unsettled_markers(keys: &[PathBuf]) -> bool {
    let Some(canonical) = keys.first() else {
        return false;
    };
    // The same incident is published for every spelling. Alias markers can
    // then follow the canonical incident across processes and confirmations.
    let id = uuid::Uuid::new_v4().to_string();
    #[cfg(unix)]
    let owner = unsafe { libc::geteuid() };
    #[cfg(not(unix))]
    let owner = 0;
    let incident = format!("{}_{owner}_{id}", coordination_key_digest(canonical));
    let canonical_persisted = persist_ownership_marker(canonical, &incident, None);
    let source = ownership_unsettled_marker_path(canonical).map(|path| path.join(&incident));
    // Try every alias even if an earlier write failed.
    keys.iter().skip(1).fold(canonical_persisted, |all, key| {
        let linked =
            canonical_persisted && persist_ownership_marker(key, &incident, source.as_deref());
        if !linked {
            // An independent unresolved marker still fences this alias if a
            // hard link could not be published.
            let _ = persist_ownership_marker(key, &incident, None);
        }
        linked && all
    })
}

fn persist_ownership_marker(key: &Path, incident: &str, source: Option<&Path>) -> bool {
    let Some(path) = ownership_unsettled_marker_path(key) else {
        return false;
    };
    if !path.exists() {
        // Publish an already writable directory containing its first
        // incident. Other UIDs must never observe a half-created fence.
        let stage = path.with_extension(format!("init-{}", uuid::Uuid::new_v4()));
        let initialized = (|| -> std::io::Result<()> {
            fs::create_dir(&stage)?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(&stage, fs::Permissions::from_mode(0o1777))?;
            }
            create_unsettled_incident(&stage, incident, source)?;
            fs::rename(&stage, &path)
        })();
        if initialized.is_ok() {
            return true;
        }
        let _ = fs::remove_file(stage.join(incident));
        let _ = fs::remove_dir(stage);
    }
    fs::symlink_metadata(&path).is_ok_and(|metadata| metadata.is_dir())
        && create_unsettled_incident(&path, incident, source).is_ok()
}

fn create_unsettled_incident(
    directory: &Path,
    incident: &str,
    source: Option<&Path>,
) -> std::io::Result<()> {
    if let Some(source) = source {
        return fs::hard_link(source, directory.join(incident));
    }
    let mut options = fs::OpenOptions::new();
    options.create_new(true).write(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options.open(directory.join(incident))?;
    file.write_all(b"U")?;
    file.write_all(incident.as_bytes())?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        // Alias readers on another UID must be able to validate completion,
        // even if the creator's umask normally makes files private.
        file.set_permissions(fs::Permissions::from_mode(0o644))?;
    }
    file.sync_all()
}

/// Resolve a stable binding key even when an invocation has removed or
/// temporarily renamed the workspace root. Canonicalization is preferred so
/// symlink aliases converge while the path exists; the lexical absolute form
/// is the fail-closed fallback once the binding has disappeared.
fn workspace_binding_key(workspace_root: &Path) -> Option<PathBuf> {
    if let Ok(canonical) = workspace_root.canonicalize() {
        return Some(canonical);
    }
    workspace_lexical_key(workspace_root)
}

fn workspace_lexical_key(workspace_root: &Path) -> Option<PathBuf> {
    let absolute = if workspace_root.is_absolute() {
        workspace_root.to_path_buf()
    } else {
        std::env::current_dir().ok()?.join(workspace_root)
    };
    let mut normalized = PathBuf::new();
    for component in absolute.components() {
        match component {
            Component::Prefix(prefix) => normalized.push(prefix.as_os_str()),
            Component::RootDir => normalized.push(Path::new(std::path::MAIN_SEPARATOR_STR)),
            Component::CurDir => {}
            Component::ParentDir => {
                normalized.pop();
            }
            Component::Normal(value) => normalized.push(value),
        }
    }
    (!normalized.as_os_str().is_empty()).then_some(normalized)
}

/// Return the current epoch for the bound workspace. If registration cannot
/// be completed, return `None`; callers then fail closed and emit no receipt.
pub fn workspace_writer_epoch(workspace_root: &Path) -> Option<u64> {
    let state = writer_epoch_state(workspace_root)?;
    Some(state.epoch.load(std::sync::atomic::Ordering::Acquire))
}

/// Put a workspace into a fail-closed observation quarantine after an
/// invocation whose descendants could not be proven dead.  The quarantine is
/// scoped to the canonical workspace root and is intentionally sticky for the
/// lifetime of this process.  A new session/workspace binding gets a fresh
/// state; no caller may silently re-baseline a potentially still-running
/// descendant.
pub fn mark_workspace_observation_unsettled(workspace_root: &Path) -> bool {
    mark_workspace_observation_quarantine(workspace_root, true)
}

/// Retain the admitted observation state across root renames or retargeting.
/// This handle carries attribution state only; it does not acquire a writer lease.
#[derive(Clone)]
pub struct WorkspaceAttributionState {
    state: Arc<WriterEpochState>,
    aliases: Vec<PathBuf>,
}
impl WorkspaceAttributionState {
    pub fn capture(root: &Path) -> Option<Self> {
        let mut aliases = vec![workspace_binding_key(root)?];
        if let Some(key) = workspace_lexical_key(root)
            && !aliases.contains(&key)
        {
            aliases.push(key);
        }
        Some(Self {
            state: writer_epoch_state(root)?,
            aliases,
        })
    }
    pub fn quarantine(&self) {
        quarantine_observation_state(&self.state, self.aliases.clone(), false);
    }
    pub fn mark_unsettled(&self) {
        quarantine_observation_state(&self.state, self.aliases.clone(), true);
    }

    fn clear_after_confirmation(&self) {
        let quarantine_map =
            QUARANTINED_WRITER_STATES.get_or_init(|| std::sync::Mutex::new(Default::default()));
        let mut quarantined = recover_mutex(quarantine_map);
        self.state
            .epoch
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        self.state
            .ownership_unsettled
            .store(false, std::sync::atomic::Ordering::Release);
        self.state
            .quarantined
            .store(false, std::sync::atomic::Ordering::Release);
        quarantined.retain(|_, state| !Arc::ptr_eq(state, &self.state));
    }
}
fn mark_workspace_observation_quarantine(root: &Path, unsettled: bool) -> bool {
    let Some(handle) = WorkspaceAttributionState::capture(root) else {
        return false;
    };
    if unsettled {
        handle.mark_unsettled();
    } else {
        handle.quarantine();
    }
    true
}
fn quarantine_observation_state(
    state: &Arc<WriterEpochState>,
    mut aliases: Vec<PathBuf>,
    ownership_unsettled: bool,
) {
    let was_quarantined = state
        .quarantined
        .swap(true, std::sync::atomic::Ordering::AcqRel);
    let newly_unsettled = if ownership_unsettled {
        !state
            .ownership_unsettled
            .swap(true, std::sync::atomic::Ordering::AcqRel)
    } else {
        false
    };
    let epoch = state
        .epoch
        .fetch_add(1, std::sync::atomic::Ordering::AcqRel)
        .wrapping_add(1);
    if !was_quarantined || newly_unsettled {
        // Correlate later refusals without logging local paths or shell input.
        let root_digest = aliases.first().map(|root| observation_root_digest(root));
        tracing::warn!(
            component = "workspace_observation",
            operation = "quarantine",
            reason = if ownership_unsettled {
                "ownership_unsettled"
            } else {
                "attribution_uncertain"
            },
            root_digest,
            epoch,
            "workspace observations quarantined for the lifetime of this executor process"
        );
    }
    // Preserve every alias that was registered while the invocation still
    // held the state. This closes the symlink/rebind race: a terminal path
    // lookup must quarantine the pre-existing state, not create a new clean
    // state for the symlink's new target.
    let epochs = WRITER_EPOCHS.get_or_init(|| std::sync::Mutex::new(Default::default()));
    {
        let map = recover_mutex(epochs);
        for (alias, weak) in map.iter() {
            if weak
                .upgrade()
                .is_some_and(|candidate| Arc::ptr_eq(&candidate, state))
                && !aliases.iter().any(|existing| existing == alias)
            {
                aliases.push(alias.clone());
            }
        }
    }
    if ownership_unsettled && !persist_ownership_unsettled_markers(&aliases) {
        tracing::error!(
            component = "workspace_observation",
            operation = "persistent_quarantine",
            "could not install the cross-process ownership fence; keeping the local fence and rejecting further workspace work"
        );
    }
    let quarantine_map =
        QUARANTINED_WRITER_STATES.get_or_init(|| std::sync::Mutex::new(Default::default()));
    let mut quarantined = recover_mutex(quarantine_map);
    for alias in aliases {
        quarantined.insert(alias, state.clone());
    }
}

/// A settled foreground process group is sufficient to close the current
/// synchronous call, but not to prove that a descendant never escaped into a
/// new session. Prevent subsequent fingerprint attribution without promoting
/// that weaker provenance into a terminal ownership failure.
pub fn quarantine_after_weak_receipt(workspace_root: &Path, ownership: Option<&str>) -> bool {
    if ownership == Some(FOREGROUND_PROCESS_GROUP_OWNERSHIP) {
        mark_workspace_observation_quarantine(workspace_root, false)
    } else {
        false
    }
}

/// Whether observations for this workspace are quarantined.  This is exposed
/// for host telemetry and deterministic tests; the actual safety decision is
/// made inside [`WorkspaceFingerprint::capture`].
pub fn workspace_observation_is_quarantined(workspace_root: &Path) -> Option<bool> {
    let state = writer_epoch_state(workspace_root)?;
    Some(state.quarantined.load(std::sync::atomic::Ordering::Acquire))
}

/// Whether the executor positively failed to settle invocation ownership.
/// Unlike attribution quarantine, this is a terminal completion barrier.
pub fn workspace_ownership_is_unsettled(workspace_root: &Path) -> Option<bool> {
    let lexical = workspace_lexical_key(workspace_root)?;
    let mut keys = vec![lexical];
    if let Ok(canonical) = workspace_root.canonicalize()
        && !keys.contains(&canonical)
    {
        keys.push(canonical);
    }
    if let Some(quarantined) = QUARANTINED_WRITER_STATES.get() {
        let quarantined = recover_mutex(quarantined);
        if keys.iter().any(|key| {
            quarantined.get(key).is_some_and(|state| {
                state
                    .ownership_unsettled
                    .load(std::sync::atomic::Ordering::Acquire)
            })
        }) {
            return Some(true);
        }
    }
    if let Some(epochs) = WRITER_EPOCHS.get() {
        let epochs = recover_mutex(epochs);
        if keys.iter().any(|key| {
            epochs
                .get(key)
                .and_then(std::sync::Weak::upgrade)
                .is_some_and(|state| {
                    state
                        .ownership_unsettled
                        .load(std::sync::atomic::Ordering::Acquire)
                })
        }) {
            return Some(true);
        }
    }
    Some(
        keys.iter()
            .any(|key| ownership_unsettled_marker_exists(key)),
    )
}

/// Why a workspace lease could not be admitted.  This is intentionally a
/// small classification: callers must distinguish a safe retry after
/// contention from a binding that needs repair or ownership that must never
/// be replayed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkspaceLeaseFailure {
    OwnershipUnsettled,
    BindingUnavailable,
    CoordinationHostUnsupported,
    Contended,
    Cancelled,
    WatcherUnavailable,
    WatcherCapacity {
        active: usize,
        requested: usize,
        limit: usize,
    },
}

impl std::fmt::Display for WorkspaceLeaseFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::CoordinationHostUnsupported => formatter.write_str(
                "Local workspace execution requires a root-owned, sticky, world-writable temporary directory (/tmp on Linux, /private/tmp on macOS). This host does not provide the trusted coordination root; use a supported host or ask its administrator to provision it. Workspace rebinding and cache overrides cannot repair this host prerequisite.",
            ),
            Self::WatcherCapacity {
                active,
                requested,
                limit,
            } => write!(
                formatter,
                "macOS workspace watcher capacity exceeded (active_descriptors={active}, requested_descriptors={requested}, limit={limit}); no receipt authority was granted"
            ),
            other => write!(formatter, "workspace lease admission failed: {other:?}"),
        }
    }
}

impl std::error::Error for WorkspaceLeaseFailure {}

impl WorkspaceLeaseFailure {
    fn from_watch_error(error: &std::io::Error) -> Self {
        error
            .get_ref()
            .and_then(|source| source.downcast_ref::<Self>())
            .copied()
            .unwrap_or(if error.kind() == std::io::ErrorKind::Interrupted {
                Self::Cancelled
            } else {
                Self::WatcherUnavailable
            })
    }

    fn transient_capacity(self) -> bool {
        matches!(self, Self::WatcherCapacity { requested, limit, .. } if requested <= limit && limit > 0)
    }
}

pub fn classify_workspace_lease_failure(workspace_root: &Path) -> WorkspaceLeaseFailure {
    if workspace_ownership_is_unsettled(workspace_root) == Some(true) {
        WorkspaceLeaseFailure::OwnershipUnsettled
    } else if !workspace_root.exists() {
        WorkspaceLeaseFailure::BindingUnavailable
    } else if validate_workspace_coordination_host().is_err() {
        WorkspaceLeaseFailure::CoordinationHostUnsupported
    } else {
        WorkspaceLeaseFailure::Contended
    }
}

/// Admit a recursively-dispatched writer without blocking an async runtime.
///
/// `run_script` is an opaque workspace writer, so its top-level invocation
/// owns the same exclusive lease as Bash and typed writers. Authenticated RPC
/// callbacks re-use that parent authority through a task-local marker and do
/// not acquire another lease; no unauthenticated caller may request that
/// re-entrant route.
pub async fn begin_workspace_writer_with_options(
    workspace_root: &Path,
    cancel_token: Option<&CancellationToken>,
    max_wait: Duration,
) -> Result<WorkspaceWriterGuard, WorkspaceLeaseFailure> {
    let lease =
        acquire_workspace_mutation_lease_with_options(workspace_root, cancel_token, max_wait)
            .await?;
    begin_workspace_writer_after_lease(workspace_root, lease)
        .ok_or(WorkspaceLeaseFailure::BindingUnavailable)
}

/// Turn an already admitted workspace lease into the opaque writer owner.
pub fn begin_workspace_writer_after_lease(
    workspace_root: &Path,
    lease: WorkspaceObservationLease,
) -> Option<WorkspaceWriterGuard> {
    if workspace_root.canonicalize().ok()? != lease.binding_identity.canonical
        || !lease.coordination_integrity_valid()
    {
        return None;
    }
    let state = writer_epoch_state(workspace_root)?;
    state
        .active
        .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
    state
        .epoch
        .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
    Some(WorkspaceWriterGuard { state, lease })
}

pub struct WorkspaceObservationLease {
    locks: Vec<CrossProcessFileLock>,
    binding_identity: WorkspaceBindingIdentity,
    additional_bindings: Vec<WorkspaceBindingIdentity>,
    attributions: Vec<WorkspaceAttributionState>,
    writer_state: Arc<WriterEpochState>,
    tamper_watch: GenerationTamperWatch,
}

impl WorkspaceObservationLease {
    /// Persist uncertainty for every workspace the writer could have changed.
    pub fn mark_unsettled(&self) {
        for attribution in &self.attributions {
            attribution.mark_unsettled();
        }
    }

    /// Whether this lease's primary tree covers the requested path.
    pub fn covers_workspace(&self, root: &Path) -> bool {
        root.canonicalize().is_ok_and(|canonical| {
            canonical != self.binding_identity.canonical
                && canonical.starts_with(&self.binding_identity.canonical)
        })
    }

    /// Verify that the external coordination paths, kernel event history, and
    /// bound workspace components still name the generation admitted before
    /// execution. Sticky attribution quarantine is deliberately not part of
    /// this predicate: quarantine means receipts are unsafe, not that the
    /// exclusive coordination lock stopped serializing admitted work.
    pub fn coordination_integrity_valid(&self) -> bool {
        self.binding_identity.is_unchanged()
            && self
                .additional_bindings
                .iter()
                .all(WorkspaceBindingIdentity::is_unchanged)
            && self.tamper_watch.is_untampered()
            && self
                .locks
                .iter()
                .all(CrossProcessFileLock::path_identity_is_unchanged)
    }

    /// Whether this lease may mint mutation, observation, verification, or
    /// convergence receipts. Quarantine is sticky and cannot be cleared by a
    /// later successful command.
    pub fn receipt_authority_valid(&self) -> bool {
        self.coordination_integrity_valid()
            && !self
                .writer_state
                .quarantined
                .load(std::sync::atomic::Ordering::Acquire)
            && !self
                .writer_state
                .ownership_unsettled
                .load(std::sync::atomic::Ordering::Acquire)
    }

    /// Backwards-compatible spelling for existing receipt gates. Use
    /// `coordination_integrity_valid` when deciding whether an admitted
    /// command lost its serialization/binding authority.
    pub fn integrity_valid(&self) -> bool {
        self.receipt_authority_valid()
    }
}

/// Kernel-backed sticky evidence that a coordination inode or any lexical
/// binding component was modified, renamed, or unlinked while a writer held
/// the generation. End-state inode checks alone miss unlink→recreate→restore
/// attacks, which can briefly admit a second lock generation.
struct GenerationTamperWatch {
    #[cfg(target_os = "linux")]
    subscription: GenerationWatchSubscription,
    #[cfg(target_os = "macos")]
    watcher: MacOsGenerationTamperWatch,
}

#[cfg(target_os = "macos")]
const MACOS_WATCH_DESCRIPTOR_HEADROOM: usize = 64;
#[cfg(target_os = "macos")]
static MACOS_WATCH_DESCRIPTORS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

#[cfg(target_os = "macos")]
fn macos_watch_descriptor_limit(soft_limit: usize) -> usize {
    (soft_limit / 4).min(soft_limit.saturating_sub(MACOS_WATCH_DESCRIPTOR_HEADROOM))
}

/// Account for the kqueue and every retained vnode description before opening
/// any of them. This is a process resource budget, not workspace authority.
#[cfg(target_os = "macos")]
struct MacOsWatchDescriptorReservation {
    descriptors: usize,
}

#[cfg(target_os = "macos")]
impl MacOsWatchDescriptorReservation {
    fn reserve(descriptors: usize) -> std::io::Result<Self> {
        let mut resource_limit = unsafe { std::mem::zeroed::<libc::rlimit>() };
        if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &raw mut resource_limit) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
        let limit = macos_watch_descriptor_limit(
            usize::try_from(resource_limit.rlim_cur).unwrap_or(usize::MAX),
        );
        MACOS_WATCH_DESCRIPTORS
            .fetch_update(
                std::sync::atomic::Ordering::AcqRel,
                std::sync::atomic::Ordering::Acquire,
                |active| {
                    active
                        .checked_add(descriptors)
                        .filter(|next| *next <= limit)
                },
            )
            .map_err(|active| {
                std::io::Error::other(WorkspaceLeaseFailure::WatcherCapacity {
                    active,
                    requested: descriptors,
                    limit,
                })
            })?;
        Ok(Self { descriptors })
    }
}

#[cfg(target_os = "macos")]
impl Drop for MacOsWatchDescriptorReservation {
    fn drop(&mut self) {
        MACOS_WATCH_DESCRIPTORS.fetch_sub(self.descriptors, std::sync::atomic::Ordering::AcqRel);
    }
}

#[cfg(target_os = "macos")]
struct MacOsGenerationTamperWatch {
    kqueue: std::os::fd::OwnedFd,
    _watched_paths: Vec<std::fs::File>,
    tampered: std::sync::atomic::AtomicBool,
    poll_gate: std::sync::Mutex<()>,
    // Last field: close all descriptors before making the capacity reusable.
    _descriptor_reservation: MacOsWatchDescriptorReservation,
}

#[cfg(target_os = "macos")]
impl MacOsGenerationTamperWatch {
    fn arm(
        locks: &[CrossProcessFileLock],
        binding_paths: impl IntoIterator<Item = WorkspacePathIdentity>,
        cancel_token: Option<&CancellationToken>,
    ) -> std::io::Result<Self> {
        Self::arm_before_register(locks, binding_paths, cancel_token, || {})
    }

    fn arm_before_register(
        locks: &[CrossProcessFileLock],
        binding_paths: impl IntoIterator<Item = WorkspacePathIdentity>,
        cancel_token: Option<&CancellationToken>,
        before_register: impl FnOnce(),
    ) -> std::io::Result<Self> {
        use std::os::fd::{AsRawFd, FromRawFd};

        if cancel_token.is_some_and(CancellationToken::is_cancelled) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::Interrupted,
                "workspace generation watch registration was cancelled",
            ));
        }
        let binding_paths = binding_paths.into_iter().collect::<Vec<_>>();
        let requested = locks
            .len()
            .checked_add(binding_paths.len())
            .and_then(|paths| paths.checked_add(1))
            .ok_or_else(|| std::io::Error::other("macOS workspace watcher size overflow"))?;
        // Declare the reservation before owned descriptors so every error path
        // closes partial registrations before refunding their capacity.
        let descriptor_reservation = MacOsWatchDescriptorReservation::reserve(requested)?;
        let lock_mask = libc::NOTE_ATTRIB
            | libc::NOTE_DELETE
            | libc::NOTE_EXTEND
            | libc::NOTE_LINK
            | libc::NOTE_RENAME
            | libc::NOTE_REVOKE
            | libc::NOTE_WRITE;
        let binding_mask = libc::NOTE_DELETE | libc::NOTE_RENAME | libc::NOTE_REVOKE;
        // Duplicate the admitted witness descriptions instead of resolving
        // their replaceable pathnames again.
        let mut specifications = locks
            .iter()
            .map(|lock| Ok((lock.file.try_clone()?, lock_mask)))
            .collect::<std::io::Result<Vec<_>>>()?;
        for identity in binding_paths {
            let file = Self::open_binding_descriptor(&identity, || {})?;
            specifications.push((file, binding_mask));
        }
        if cancel_token.is_some_and(CancellationToken::is_cancelled) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::Interrupted,
                "workspace generation watch registration was cancelled",
            ));
        }

        let raw_kqueue = unsafe { libc::kqueue() };
        if raw_kqueue < 0 {
            return Err(std::io::Error::last_os_error());
        }
        let kqueue = unsafe { std::os::fd::OwnedFd::from_raw_fd(raw_kqueue) };
        if unsafe { libc::fcntl(raw_kqueue, libc::F_SETFD, libc::FD_CLOEXEC) } < 0 {
            return Err(std::io::Error::last_os_error());
        }

        before_register();
        let mut watched_paths = Vec::with_capacity(specifications.len());
        for (file, mask) in specifications {
            if cancel_token.is_some_and(CancellationToken::is_cancelled) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::Interrupted,
                    "workspace generation watch registration was cancelled",
                ));
            }
            let change = libc::kevent {
                ident: file.as_raw_fd() as libc::uintptr_t,
                filter: libc::EVFILT_VNODE,
                flags: libc::EV_ADD | libc::EV_CLEAR,
                fflags: mask,
                data: 0,
                udata: std::ptr::null_mut(),
            };
            if unsafe {
                libc::kevent(
                    kqueue.as_raw_fd(),
                    &raw const change,
                    1,
                    std::ptr::null_mut(),
                    0,
                    std::ptr::null(),
                )
            } < 0
            {
                return Err(std::io::Error::last_os_error());
            }
            watched_paths.push(file);
        }

        if cancel_token.is_some_and(CancellationToken::is_cancelled) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::Interrupted,
                "workspace generation watch registration was cancelled",
            ));
        }
        Ok(Self {
            kqueue,
            _watched_paths: watched_paths,
            tampered: std::sync::atomic::AtomicBool::new(false),
            poll_gate: std::sync::Mutex::new(()),
            _descriptor_reservation: descriptor_reservation,
        })
    }

    fn open_binding_descriptor(
        identity: &WorkspacePathIdentity,
        before_validate: impl FnOnce(),
    ) -> std::io::Result<fs::File> {
        use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
        let mut options = fs::OpenOptions::new();
        options.read(true).custom_flags(
            libc::O_EVTONLY
                | libc::O_CLOEXEC
                | if identity.file_type == libc::S_IFLNK as u32 {
                    libc::O_SYMLINK
                } else {
                    libc::O_NOFOLLOW
                },
        );
        let file = options.open(&identity.path)?;
        before_validate();
        let metadata = file.metadata()?;
        if metadata.dev() != identity.device
            || metadata.ino() != identity.inode
            || metadata.mode() & FILE_TYPE_MASK != identity.file_type
        {
            return Err(std::io::Error::other(
                "workspace watch descriptor identity changed",
            ));
        }
        Ok(file)
    }

    fn is_untampered(&self) -> bool {
        self.is_untampered_before_poll(|| {})
    }

    fn is_untampered_before_poll(&self, before_poll: impl FnOnce()) -> bool {
        use std::os::fd::AsRawFd;

        if self.tampered.load(std::sync::atomic::Ordering::Acquire) {
            return false;
        }
        before_poll();
        let Ok(_poll_guard) = self.poll_gate.lock() else {
            self.tampered
                .store(true, std::sync::atomic::Ordering::Release);
            return false;
        };
        // Another validator may have consumed the event while we waited.
        // EV_CLEAR's empty queue must never undo permanent revocation.
        if self.tampered.load(std::sync::atomic::Ordering::Acquire) {
            return false;
        }
        let mut event = unsafe { std::mem::zeroed::<libc::kevent>() };
        let timeout = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        let event_count = unsafe {
            libc::kevent(
                self.kqueue.as_raw_fd(),
                std::ptr::null(),
                0,
                &raw mut event,
                1,
                &raw const timeout,
            )
        };
        if event_count != 0 {
            self.tampered
                .store(true, std::sync::atomic::Ordering::Release);
            return false;
        }
        true
    }
}

impl GenerationTamperWatch {
    fn arm(
        locks: &[CrossProcessFileLock],
        binding_paths: impl IntoIterator<Item = WorkspacePathIdentity>,
        cancel_token: Option<&CancellationToken>,
    ) -> std::io::Result<Self> {
        #[cfg(target_os = "linux")]
        {
            let lock_mask = libc::IN_ATTRIB
                | libc::IN_DELETE_SELF
                | libc::IN_MODIFY
                | libc::IN_MOVE_SELF
                | libc::IN_UNMOUNT;
            let binding_mask = libc::IN_DELETE_SELF | libc::IN_MOVE_SELF | libc::IN_UNMOUNT;
            let mut specifications = HashMap::<PathBuf, u32>::new();
            for path in locks.iter().map(|lock| lock.path.clone()) {
                specifications
                    .entry(path)
                    .and_modify(|mask| *mask |= lock_mask)
                    .or_insert(lock_mask);
            }
            for path in binding_paths.into_iter().map(|identity| identity.path) {
                // Only self-removal/rebinding is generation tamper. Ordinary
                // writes below a watched workspace directory legitimately
                // change that directory's metadata and must remain receiptable.
                specifications
                    .entry(path)
                    .and_modify(|mask| *mask |= binding_mask)
                    .or_insert(binding_mask);
            }
            let subscription = generation_watch_registry()?.register(
                specifications
                    .into_iter()
                    .map(|(path, mask)| GenerationWatchSpec { path, mask })
                    .collect(),
                cancel_token,
            )?;
            Ok(Self { subscription })
        }
        #[cfg(target_os = "macos")]
        {
            Ok(Self {
                watcher: MacOsGenerationTamperWatch::arm(locks, binding_paths, cancel_token)?,
            })
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        {
            let _ = (locks, binding_paths, cancel_token);
            Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "workspace generation tamper watch is unavailable",
            ))
        }
    }

    fn is_untampered(&self) -> bool {
        #[cfg(target_os = "linux")]
        {
            self.subscription.is_untampered()
        }
        #[cfg(target_os = "macos")]
        {
            self.watcher.is_untampered()
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        {
            false
        }
    }
}

#[cfg(target_os = "linux")]
#[derive(Debug)]
struct GenerationWatchSpec {
    path: PathBuf,
    mask: u32,
}

/// One process-level inotify instance multiplexes every live workspace
/// generation.  A per-lease inotify fd exhausts Linux's relatively small
/// `max_user_instances` limit at ordinary multi-user concurrency (128 on many
/// hosts). Registrations remain independently fail-closed while descriptors
/// and the event reader stay bounded at the process boundary.
#[cfg(target_os = "linux")]
struct GenerationWatchRegistry {
    commands: mpsc::Sender<GenerationWatchCommand>,
    alive: Arc<std::sync::atomic::AtomicBool>,
}

#[cfg(target_os = "linux")]
struct GenerationWatchSubscription {
    id: u64,
    tampered: Arc<std::sync::atomic::AtomicBool>,
    registry: Arc<GenerationWatchRegistry>,
}

#[cfg(target_os = "linux")]
struct GenerationWatchAdmission {
    id: Option<u64>,
    commands: mpsc::Sender<GenerationWatchCommand>,
    alive: Arc<std::sync::atomic::AtomicBool>,
}

#[cfg(target_os = "linux")]
impl GenerationWatchAdmission {
    fn commit(mut self) -> u64 {
        self.id.take().expect("uncommitted watch admission")
    }

    fn retire_and_wait(mut self) -> bool {
        let Some(id) = self.id.take() else {
            return true;
        };
        let (reply, response) = mpsc::sync_channel(1);
        if self
            .commands
            .send(GenerationWatchCommand::Retire {
                id,
                reply: Some(reply),
            })
            .is_err()
            || response
                .recv_timeout(GENERATION_WATCH_CONTROL_TIMEOUT)
                .is_err()
        {
            self.alive
                .store(false, std::sync::atomic::Ordering::Release);
            return false;
        }
        true
    }
}

#[cfg(target_os = "linux")]
impl Drop for GenerationWatchAdmission {
    fn drop(&mut self) {
        if let Some(id) = self.id.take() {
            let _ = self
                .commands
                .send(GenerationWatchCommand::Retire { id, reply: None });
        }
    }
}

#[cfg(target_os = "linux")]
impl GenerationWatchSubscription {
    fn is_untampered(&self) -> bool {
        if !self
            .registry
            .alive
            .load(std::sync::atomic::Ordering::Acquire)
            || self.tampered.load(std::sync::atomic::Ordering::Acquire)
        {
            return false;
        }
        let (reply, response) = mpsc::sync_channel(1);
        if self
            .registry
            .commands
            .send(GenerationWatchCommand::Check { id: self.id, reply })
            .is_err()
        {
            return false;
        }
        response
            .recv_timeout(GENERATION_WATCH_CONTROL_TIMEOUT)
            .unwrap_or(false)
    }
}

#[cfg(target_os = "linux")]
impl Drop for GenerationWatchSubscription {
    fn drop(&mut self) {
        let _ = self
            .registry
            .commands
            .send(GenerationWatchCommand::Unregister { id: self.id });
    }
}

#[cfg(target_os = "linux")]
enum GenerationWatchCommand {
    Register {
        specifications: Vec<GenerationWatchSpec>,
        tampered: Arc<std::sync::atomic::AtomicBool>,
        cancelled: Arc<std::sync::atomic::AtomicBool>,
        retire_commands: mpsc::Sender<GenerationWatchCommand>,
        alive: Arc<std::sync::atomic::AtomicBool>,
        reply: mpsc::SyncSender<Result<GenerationWatchAdmission, String>>,
    },
    Check {
        id: u64,
        reply: mpsc::SyncSender<bool>,
    },
    Unregister {
        id: u64,
    },
    Retire {
        id: u64,
        reply: Option<mpsc::SyncSender<()>>,
    },
    #[cfg(test)]
    Stats {
        reply: mpsc::SyncSender<(usize, usize)>,
    },
    #[cfg(test)]
    ContainsPath {
        path: PathBuf,
        reply: mpsc::SyncSender<bool>,
    },
}

#[cfg(target_os = "linux")]
struct ActiveGenerationSubscription {
    tampered: Arc<std::sync::atomic::AtomicBool>,
    watches: Vec<(i32, u32)>,
}

#[cfg(target_os = "linux")]
struct MultiplexedWatchEntry {
    path: PathBuf,
    subscribers: HashMap<u64, u32>,
}

#[cfg(target_os = "linux")]
struct GenerationWatchWorker {
    fd: std::os::fd::OwnedFd,
    next_subscription_id: u64,
    subscriptions: HashMap<u64, ActiveGenerationSubscription>,
    watches_by_descriptor: HashMap<i32, MultiplexedWatchEntry>,
    descriptor_by_path: HashMap<PathBuf, i32>,
}

#[cfg(target_os = "linux")]
impl GenerationWatchWorker {
    fn new(fd: std::os::fd::OwnedFd) -> Self {
        Self {
            fd,
            next_subscription_id: 1,
            subscriptions: HashMap::new(),
            watches_by_descriptor: HashMap::new(),
            descriptor_by_path: HashMap::new(),
        }
    }

    fn run(
        mut self,
        commands: mpsc::Receiver<GenerationWatchCommand>,
        alive: Arc<std::sync::atomic::AtomicBool>,
    ) {
        struct LivenessGuard(Arc<std::sync::atomic::AtomicBool>);
        impl Drop for LivenessGuard {
            fn drop(&mut self) {
                self.0.store(false, std::sync::atomic::Ordering::Release);
            }
        }
        let _liveness = LivenessGuard(alive);
        loop {
            self.drain_events();
            match commands.recv_timeout(Duration::from_millis(5)) {
                Ok(GenerationWatchCommand::Register {
                    specifications,
                    tampered,
                    cancelled,
                    retire_commands,
                    alive,
                    reply,
                }) => {
                    self.drain_events();
                    let outcome = if cancelled.load(std::sync::atomic::Ordering::Acquire) {
                        Err("workspace generation watcher registration was cancelled; no receipt authority was granted".to_string())
                    } else {
                        self.register(specifications, tampered)
                    };
                    if cancelled.load(std::sync::atomic::Ordering::Acquire) {
                        if let Ok(id) = outcome {
                            self.unregister(id);
                        }
                        let _ = reply.send(Err(
                            "workspace generation watcher registration was cancelled; no receipt authority was granted".to_string(),
                        ));
                    } else {
                        let outcome = outcome.map(|id| GenerationWatchAdmission {
                            id: Some(id),
                            commands: retire_commands,
                            alive,
                        });
                        if let Err(error) = reply.send(outcome)
                            && let Ok(mut admission) = error.0
                            && let Some(id) = admission.id.take()
                        {
                            // The acquiring caller cancelled or timed out after
                            // admission. Retire the orphaned subscription before
                            // another generation can reuse its descriptors.
                            self.unregister(id);
                            self.drain_events();
                        }
                    }
                }
                Ok(GenerationWatchCommand::Check { id, reply }) => {
                    // This drain is the synchronization fence between a
                    // filesystem event and a receipt authority check.
                    self.drain_events();
                    let valid = self.subscriptions.get(&id).is_some_and(|subscription| {
                        !subscription
                            .tampered
                            .load(std::sync::atomic::Ordering::Acquire)
                    });
                    let _ = reply.send(valid);
                }
                Ok(GenerationWatchCommand::Unregister { id }) => {
                    self.drain_events();
                    self.unregister(id);
                    // `inotify_rm_watch` queues IN_IGNORED. Drain it before a
                    // later registration can receive a recycled descriptor.
                    self.drain_events();
                }
                Ok(GenerationWatchCommand::Retire { id, reply }) => {
                    self.drain_events();
                    self.unregister(id);
                    self.drain_events();
                    if let Some(reply) = reply {
                        let _ = reply.send(());
                    }
                }
                #[cfg(test)]
                Ok(GenerationWatchCommand::Stats { reply }) => {
                    self.drain_events();
                    let _ =
                        reply.send((self.subscriptions.len(), self.watches_by_descriptor.len()));
                }
                #[cfg(test)]
                Ok(GenerationWatchCommand::ContainsPath { path, reply }) => {
                    self.drain_events();
                    let _ = reply.send(self.descriptor_by_path.contains_key(&path));
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }
        }
        for subscription in self.subscriptions.values() {
            subscription
                .tampered
                .store(true, std::sync::atomic::Ordering::Release);
        }
    }

    fn register(
        &mut self,
        specifications: Vec<GenerationWatchSpec>,
        tampered: Arc<std::sync::atomic::AtomicBool>,
    ) -> Result<u64, String> {
        let additional_paths = specifications
            .iter()
            .filter(|specification| !self.descriptor_by_path.contains_key(&specification.path))
            .count();
        if self
            .descriptor_by_path
            .len()
            .saturating_add(additional_paths)
            > MAX_ACTIVE_GENERATION_WATCH_PATHS
        {
            return Err(format!(
                "workspace generation watcher capacity exceeded (active_paths={}, requested_new_paths={}, limit={MAX_ACTIVE_GENERATION_WATCH_PATHS}); no receipt authority was granted",
                self.descriptor_by_path.len(),
                additional_paths,
            ));
        }

        let id = self.next_subscription_id;
        self.next_subscription_id = self.next_subscription_id.wrapping_add(1).max(1);
        self.subscriptions.insert(
            id,
            ActiveGenerationSubscription {
                tampered,
                watches: Vec::with_capacity(specifications.len()),
            },
        );
        for specification in specifications {
            let descriptor = match self.add_watch(&specification.path, specification.mask) {
                Ok(descriptor) => descriptor,
                Err(error) => {
                    self.unregister(id);
                    self.drain_events();
                    return Err(format!(
                        "failed to arm workspace generation watcher for {}: {error}; no receipt authority was granted",
                        specification.path.display()
                    ));
                }
            };
            let entry = self
                .watches_by_descriptor
                .entry(descriptor)
                .or_insert_with(|| MultiplexedWatchEntry {
                    path: specification.path.clone(),
                    subscribers: HashMap::new(),
                });
            if entry.path != specification.path {
                self.fail_all();
                self.unregister(id);
                return Err(
                    "inotify descriptor was reused before its retired generation settled; all workspace receipt authority was revoked"
                        .to_string(),
                );
            }
            entry.subscribers.insert(id, specification.mask);
            self.descriptor_by_path
                .insert(specification.path, descriptor);
            self.subscriptions
                .get_mut(&id)
                .expect("new generation subscription")
                .watches
                .push((descriptor, specification.mask));
        }
        Ok(id)
    }

    fn add_watch(&self, path: &Path, mask: u32) -> std::io::Result<i32> {
        use std::ffi::CString;
        use std::os::fd::AsRawFd;
        use std::os::unix::ffi::OsStrExt;

        let path = CString::new(path.as_os_str().as_bytes()).map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "workspace coordination path contains an interior NUL",
            )
        })?;
        let descriptor = unsafe {
            libc::inotify_add_watch(
                self.fd.as_raw_fd(),
                path.as_ptr(),
                mask | libc::IN_DONT_FOLLOW | libc::IN_MASK_ADD,
            )
        };
        if descriptor < 0 {
            Err(std::io::Error::last_os_error())
        } else {
            Ok(descriptor)
        }
    }

    fn unregister(&mut self, id: u64) {
        use std::os::fd::AsRawFd;

        let Some(subscription) = self.subscriptions.remove(&id) else {
            return;
        };
        let mut retired = Vec::new();
        for (descriptor, _) in subscription.watches {
            let Some(entry) = self.watches_by_descriptor.get_mut(&descriptor) else {
                continue;
            };
            entry.subscribers.remove(&id);
            if entry.subscribers.is_empty() {
                retired.push((descriptor, entry.path.clone()));
            }
        }
        for (descriptor, path) in retired {
            self.watches_by_descriptor.remove(&descriptor);
            self.descriptor_by_path.remove(&path);
            let _ = unsafe { libc::inotify_rm_watch(self.fd.as_raw_fd(), descriptor) };
        }
    }

    fn fail_all(&self) {
        for subscription in self.subscriptions.values() {
            subscription
                .tampered
                .store(true, std::sync::atomic::Ordering::Release);
        }
    }

    fn drain_events(&mut self) {
        use std::mem::size_of;
        use std::os::fd::AsRawFd;

        let mut buffer = [0u8; 64 * 1024];
        loop {
            let read = unsafe {
                libc::read(
                    self.fd.as_raw_fd(),
                    buffer.as_mut_ptr().cast(),
                    buffer.len(),
                )
            };
            if read > 0 {
                let mut offset = 0usize;
                let read = read as usize;
                while offset.saturating_add(size_of::<libc::inotify_event>()) <= read {
                    let event = unsafe {
                        buffer
                            .as_ptr()
                            .add(offset)
                            .cast::<libc::inotify_event>()
                            .read_unaligned()
                    };
                    let record_len =
                        size_of::<libc::inotify_event>().saturating_add(event.len as usize);
                    if record_len == 0 || offset.saturating_add(record_len) > read {
                        self.fail_all();
                        return;
                    }
                    self.apply_event(event.wd, event.mask);
                    offset = offset.saturating_add(record_len);
                }
                continue;
            }
            if read == 0 {
                self.fail_all();
                return;
            }
            let error = std::io::Error::last_os_error();
            if error.kind() == std::io::ErrorKind::WouldBlock {
                return;
            }
            if error.kind() != std::io::ErrorKind::Interrupted {
                self.fail_all();
                return;
            }
        }
    }

    fn apply_event(&mut self, descriptor: i32, mask: u32) {
        if mask & libc::IN_Q_OVERFLOW != 0 {
            self.fail_all();
            return;
        }
        let terminal = libc::IN_IGNORED | libc::IN_UNMOUNT;
        let affected = self
            .watches_by_descriptor
            .get(&descriptor)
            .map(|entry| {
                entry
                    .subscribers
                    .iter()
                    .filter_map(|(id, requested)| {
                        (mask & (*requested | terminal) != 0).then_some(*id)
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        for id in affected {
            if let Some(subscription) = self.subscriptions.get(&id) {
                subscription
                    .tampered
                    .store(true, std::sync::atomic::Ordering::Release);
            }
        }
        if mask & libc::IN_IGNORED != 0
            && let Some(entry) = self.watches_by_descriptor.remove(&descriptor)
        {
            self.descriptor_by_path.remove(&entry.path);
        }
    }
}

#[cfg(target_os = "linux")]
impl GenerationWatchRegistry {
    fn start() -> std::io::Result<Arc<Self>> {
        use std::os::fd::FromRawFd;

        let raw_fd = unsafe { libc::inotify_init1(libc::IN_CLOEXEC | libc::IN_NONBLOCK) };
        if raw_fd < 0 {
            return Err(std::io::Error::last_os_error());
        }
        let fd = unsafe { std::os::fd::OwnedFd::from_raw_fd(raw_fd) };
        let (commands, receiver) = mpsc::channel();
        let alive = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let worker_alive = alive.clone();
        thread::Builder::new()
            .name("astra-generation-watch".to_string())
            .spawn(move || GenerationWatchWorker::new(fd).run(receiver, worker_alive))?;
        Ok(Arc::new(Self { commands, alive }))
    }

    fn register(
        self: &Arc<Self>,
        specifications: Vec<GenerationWatchSpec>,
        cancel_token: Option<&CancellationToken>,
    ) -> std::io::Result<GenerationWatchSubscription> {
        if specifications.is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "workspace generation watcher received no paths",
            ));
        }
        let tampered = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let cancelled = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (reply, response) = mpsc::sync_channel(1);
        self.commands
            .send(GenerationWatchCommand::Register {
                specifications,
                tampered: tampered.clone(),
                cancelled: cancelled.clone(),
                retire_commands: self.commands.clone(),
                alive: self.alive.clone(),
                reply,
            })
            .map_err(|_| {
                std::io::Error::other(
                    "workspace generation watcher exited; no receipt authority was granted",
                )
            })?;
        let deadline = Instant::now() + GENERATION_WATCH_CONTROL_TIMEOUT;
        let admission = loop {
            if cancel_token.is_some_and(CancellationToken::is_cancelled) {
                cancelled.store(true, std::sync::atomic::Ordering::Release);
                if let Ok(Ok(admission)) = response.recv_timeout(GENERATION_WATCH_CONTROL_TIMEOUT) {
                    admission.retire_and_wait();
                }
                return Err(std::io::Error::new(
                    std::io::ErrorKind::Interrupted,
                    "workspace generation watcher registration was cancelled; no receipt authority was granted",
                ));
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                cancelled.store(true, std::sync::atomic::Ordering::Release);
                return Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "workspace generation watcher did not acknowledge registration; no receipt authority was granted",
                ));
            }
            match response.recv_timeout(remaining.min(Duration::from_millis(5))) {
                Ok(outcome) => break outcome.map_err(std::io::Error::other)?,
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    return Err(std::io::Error::other(
                        "workspace generation watcher exited during registration; no receipt authority was granted",
                    ));
                }
            }
        };
        if cancel_token.is_some_and(CancellationToken::is_cancelled) {
            cancelled.store(true, std::sync::atomic::Ordering::Release);
            admission.retire_and_wait();
            return Err(std::io::Error::new(
                std::io::ErrorKind::Interrupted,
                "workspace generation watcher registration was cancelled after admission; no receipt authority was granted",
            ));
        }
        let id = admission.commit();
        Ok(GenerationWatchSubscription {
            id,
            tampered,
            registry: self.clone(),
        })
    }

    #[cfg(test)]
    fn stats(&self) -> Option<(usize, usize)> {
        let (reply, response) = mpsc::sync_channel(1);
        self.commands
            .send(GenerationWatchCommand::Stats { reply })
            .ok()?;
        response.recv_timeout(GENERATION_WATCH_CONTROL_TIMEOUT).ok()
    }

    #[cfg(test)]
    fn contains_path(&self, path: PathBuf) -> Option<bool> {
        let (reply, response) = mpsc::sync_channel(1);
        self.commands
            .send(GenerationWatchCommand::ContainsPath { path, reply })
            .ok()?;
        response.recv_timeout(GENERATION_WATCH_CONTROL_TIMEOUT).ok()
    }
}

#[cfg(target_os = "linux")]
static GENERATION_WATCH_REGISTRY: OnceLock<Result<Arc<GenerationWatchRegistry>, String>> =
    OnceLock::new();

#[cfg(target_os = "linux")]
fn generation_watch_registry() -> std::io::Result<Arc<GenerationWatchRegistry>> {
    match GENERATION_WATCH_REGISTRY.get_or_init(|| {
        GenerationWatchRegistry::start().map_err(|error| {
            format!("failed to start process-level workspace generation watcher: {error}")
        })
    }) {
        Ok(registry) => Ok(registry.clone()),
        Err(error) => Err(std::io::Error::other(error.clone())),
    }
}

#[derive(Clone, Copy)]
enum CoordinationLockKind {
    Observation,
}

impl CoordinationLockKind {
    fn suffix(self) -> &'static str {
        match self {
            Self::Observation => "observation",
        }
    }
}

#[derive(Clone, Copy)]
enum CrossProcessLockMode {
    Exclusive,
}

struct CrossProcessFileLock {
    // The platform namespace is kernel-owned and cannot be unlinked or
    // renamed by a same-UID tool. The file remains a separate receipt-
    // integrity witness; neither layer trusts peer-controlled contents.
    _kernel_namespace: CrossProcessKernelLock,
    file: std::fs::File,
    path: PathBuf,
    #[cfg(unix)]
    device: u64,
    #[cfg(unix)]
    inode: u64,
    #[cfg(unix)]
    owner_uid: u32,
    #[cfg(unix)]
    mode: u32,
}

struct CrossProcessKernelLock {
    #[cfg(target_os = "linux")]
    _fd: std::os::fd::OwnedFd,
    #[cfg(target_os = "macos")]
    _coordination_root: std::fs::File,
}

#[derive(Debug, Clone)]
pub struct WorkspacePathIdentity {
    path: PathBuf,
    created: Option<std::time::SystemTime>,
    #[cfg(unix)]
    device: u64,
    #[cfg(unix)]
    inode: u64,
    #[cfg(unix)]
    file_type: u32,
}

/// File-type bits of `st_mode`. `libc::S_IFMT` is `u16` on macOS/BSD and
/// `u32` on Linux, while `MetadataExt::mode` is always `u32`, so the cast is
/// required on some targets and a no-op on others.
#[cfg(unix)]
#[allow(clippy::unnecessary_cast)]
const FILE_TYPE_MASK: u32 = libc::S_IFMT as u32;

impl WorkspacePathIdentity {
    fn capture(path: PathBuf) -> Option<Self> {
        Self::try_capture(path).ok()
    }

    /// Record an existing directory entry without opening it or following its final symlink.
    pub fn try_capture(path: PathBuf) -> std::io::Result<Self> {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;
        let metadata = fs::symlink_metadata(&path)?;
        Ok(Self {
            path,
            created: metadata.created().ok(),
            #[cfg(unix)]
            device: metadata.dev(),
            #[cfg(unix)]
            inode: metadata.ino(),
            #[cfg(unix)]
            file_type: metadata.mode() & FILE_TYPE_MASK,
        })
    }

    pub fn is_unchanged(&self) -> bool {
        let Ok(metadata) = fs::symlink_metadata(&self.path) else {
            return false;
        };
        self.matches_metadata(&metadata)
    }

    fn matches_metadata(&self, metadata: &fs::Metadata) -> bool {
        // A removed entry's inode can be reused before the next observation.
        if self
            .created
            .is_some_and(|created| metadata.created().ok() != Some(created))
        {
            return false;
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            metadata.dev() == self.device
                && metadata.ino() == self.inode
                && metadata.mode() & FILE_TYPE_MASK == self.file_type
        }
        #[cfg(not(unix))]
        {
            let _ = metadata;
            true
        }
    }
}

/// Admission identity for every lexical path component plus the resolved
/// target. Capturing the component chain closes parent-directory and symlink
/// replacement races which a final `canonicalize()` check alone misses.
#[derive(Debug, Clone)]
struct WorkspaceBindingIdentity {
    canonical: PathBuf,
    path_components: Vec<WorkspacePathIdentity>,
}

impl WorkspaceBindingIdentity {
    fn capture(workspace_root: &Path) -> Option<Self> {
        let lexical = workspace_lexical_key(workspace_root)?;
        let canonical = workspace_root.canonicalize().ok()?;
        let mut path_components = Vec::new();
        for binding_path in [&lexical, &canonical] {
            let mut current = PathBuf::new();
            for component in binding_path.components() {
                current.push(component.as_os_str());
                if !path_components
                    .iter()
                    .any(|identity: &WorkspacePathIdentity| identity.path == current)
                {
                    path_components.push(WorkspacePathIdentity::capture(current.clone())?);
                }
            }
        }
        Some(Self {
            canonical,
            path_components,
        })
    }

    fn is_unchanged(&self) -> bool {
        self.path_components
            .iter()
            .all(WorkspacePathIdentity::is_unchanged)
            && self
                .path_components
                .last()
                .and_then(|identity| identity.path.canonicalize().ok())
                .as_ref()
                == Some(&self.canonical)
    }
}

impl Drop for CrossProcessFileLock {
    fn drop(&mut self) {
        let _ = fs2::FileExt::unlock(&self.file);
    }
}

impl CrossProcessFileLock {
    fn path_identity_is_unchanged(&self) -> bool {
        let Ok(metadata) = fs::symlink_metadata(&self.path) else {
            return false;
        };
        if !metadata.file_type().is_file() {
            return false;
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            metadata.dev() == self.device
                && metadata.ino() == self.inode
                && metadata.nlink() == 1
                && metadata.len() == 0
                && metadata.uid() == self.owner_uid
                && metadata.mode() & 0o777 == self.mode
        }
        #[cfg(not(unix))]
        {
            // Windows shell results never receive authoritative process
            // ownership today. Existence/type is still checked so a removed
            // coordination file cannot silently look healthy.
            true
        }
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn trusted_sticky_coordination_root(metadata: &fs::Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    #[allow(clippy::unnecessary_cast)]
    let sticky_bit = libc::S_ISVTX as u32;
    metadata.is_dir()
        && metadata.uid() == 0
        && metadata.mode() & sticky_bit != 0
        && metadata.mode() & 0o002 != 0
}

/// Check the host prerequisite for local workspace execution without acquiring
/// authority or creating state. Admission still validates the root again, so
/// this early diagnostic never replaces the execution-time trust boundary.
pub fn validate_workspace_coordination_host() -> Result<(), WorkspaceLeaseFailure> {
    stable_coordination_root()
        .map(|_| ())
        .ok_or(WorkspaceLeaseFailure::CoordinationHostUnsupported)
}

fn stable_coordination_root() -> Option<PathBuf> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        #[cfg(target_os = "linux")]
        let root = PathBuf::from("/tmp");
        // `/tmp` is a symlink on macOS. Use its root-owned sticky target so
        // path validation and the OFD namespace both bind a stable inode.
        #[cfg(target_os = "macos")]
        let root = PathBuf::from("/private/tmp");
        let metadata = fs::symlink_metadata(&root).ok()?;
        // A root-owned sticky directory is the only unprivileged namespace in
        // which a different OS user cannot unlink this user's lock file. If a
        // host does not provide that contract, mutation execution is rejected
        // rather than silently falling back to a workspace-local generation.
        trusted_sticky_coordination_root(&metadata).then_some(root)
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        // No cross-user stable namespace has been established for this
        // platform. Callers fail closed and do not claim receipt authority.
        None
    }
}

fn coordination_key_digest(path: &Path) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"astra-workspace-coordination-v4\0");
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        hasher.update(path.as_os_str().as_bytes());
    }
    #[cfg(not(unix))]
    hasher.update(path.as_os_str().to_string_lossy().as_bytes());
    hasher
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CoordinationLockSpec {
    /// Kernel-owned, cross-UID mutual exclusion key. No filesystem owner can
    /// replace, unlink, or lend authority through this name.
    kernel_namespace_key: String,
    /// Persistent integrity witness owned and trusted only by this effective
    /// UID. A later UID uses a distinct inode after acquiring the same global
    /// kernel key.
    witness_path: PathBuf,
}

fn workspace_coordination_lock_specs_for_uid(
    workspace_root: &Path,
    kind: CoordinationLockKind,
    effective_uid: u32,
) -> Option<(Vec<CoordinationLockSpec>, WorkspaceBindingIdentity)> {
    let coordination_root = stable_coordination_root()?;
    let binding_identity = WorkspaceBindingIdentity::capture(workspace_root)?;
    let lexical = workspace_lexical_key(workspace_root)?;
    let mut keys = vec![lexical];
    if !keys.iter().any(|key| key == &binding_identity.canonical) {
        keys.push(binding_identity.canonical.clone());
    }
    let mut specifications = keys
        .iter()
        .map(|key| {
            let digest = coordination_key_digest(key);
            CoordinationLockSpec {
                kernel_namespace_key: format!("astra-ws-v2-{digest}-{}", kind.suffix()),
                witness_path: coordination_root.join(format!(
                    ".astra-workspace-{digest}-{}-uid-{effective_uid}.lock",
                    kind.suffix()
                )),
            }
        })
        .collect::<Vec<_>>();
    specifications
        .sort_by(|left, right| left.kernel_namespace_key.cmp(&right.kernel_namespace_key));
    specifications.dedup_by(|left, right| left.kernel_namespace_key == right.kernel_namespace_key);
    Some((specifications, binding_identity))
}

fn workspace_coordination_lock_specs(
    workspace_root: &Path,
    kind: CoordinationLockKind,
) -> Option<(Vec<CoordinationLockSpec>, WorkspaceBindingIdentity)> {
    #[cfg(unix)]
    let effective_uid = unsafe { libc::geteuid() };
    #[cfg(not(unix))]
    let effective_uid = 0;
    workspace_coordination_lock_specs_for_uid(workspace_root, kind, effective_uid)
}

fn workspace_coordination_lock_paths(
    workspace_root: &Path,
    kind: CoordinationLockKind,
) -> Option<(Vec<PathBuf>, WorkspaceBindingIdentity)> {
    workspace_coordination_lock_specs(workspace_root, kind).map(
        |(specifications, binding_identity)| {
            (
                specifications
                    .into_iter()
                    .map(|specification| specification.witness_path)
                    .collect(),
                binding_identity,
            )
        },
    )
}

/// Return the deterministic external coordination files for diagnostics and
/// tamper tests. The paths contain no secret and their contents are never
/// trusted; callers must not create or replace them during normal execution.
pub fn workspace_coordination_paths_for_diagnostics(workspace_root: &Path) -> Option<Vec<PathBuf>> {
    workspace_coordination_lock_paths(workspace_root, CoordinationLockKind::Observation)
        .map(|(paths, _)| paths)
}

fn open_coordination_lock(path: &Path) -> Option<std::fs::File> {
    let configure_safe = |options: &mut fs::OpenOptions| {
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.custom_flags(libc::O_CLOEXEC | libc::O_NOFOLLOW);
        }
    };
    let mut create_options = fs::OpenOptions::new();
    create_options
        .read(true)
        .write(true)
        .truncate(false)
        .create_new(true);
    configure_safe(&mut create_options);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        create_options.mode(0o600);
    }
    let created_file = match create_options.open(path) {
        Ok(file) => Some(file),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => None,
        Err(_) => return None,
    };
    #[cfg(unix)]
    if let Some(file) = created_file.as_ref() {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(fs::Permissions::from_mode(0o600))
            .ok()?;
    }
    // Advisory flock does not need write access. Reopen read-only so a
    // legitimate contending Astra process cannot generate a write-close
    // tamper event merely by waiting on the same stable inode.
    drop(created_file);
    let mut existing_options = fs::OpenOptions::new();
    existing_options.read(true);
    configure_safe(&mut existing_options);
    let file = existing_options.open(path).ok()?;
    let metadata = file.metadata().ok()?;
    if !metadata.is_file() || metadata.len() != 0 {
        return None;
    }
    #[cfg(unix)]
    {
        // Predictable names in /tmp are safe only when this process created
        // (or already owns) the inode. A foreign precreation is a denial of
        // service, never a second lock generation or trusted lock contents.
        if !unix_coordination_lock_metadata_is_trusted(&metadata, unsafe { libc::geteuid() }) {
            return None;
        }
    }
    Some(file)
}

#[cfg(unix)]
fn unix_coordination_lock_metadata_is_trusted(metadata: &fs::Metadata, effective_uid: u32) -> bool {
    use std::os::unix::fs::MetadataExt;
    metadata.is_file()
        && metadata.uid() == effective_uid
        && metadata.nlink() == 1
        && metadata.len() == 0
        && metadata.mode() & 0o777 == 0o600
}

fn locked_coordination_file(
    file: std::fs::File,
    path: PathBuf,
    kernel_namespace: CrossProcessKernelLock,
) -> Option<CrossProcessFileLock> {
    let metadata = file.metadata().ok()?;
    Some(CrossProcessFileLock {
        _kernel_namespace: kernel_namespace,
        file,
        path,
        #[cfg(unix)]
        device: {
            use std::os::unix::fs::MetadataExt;
            metadata.dev()
        },
        #[cfg(unix)]
        inode: {
            use std::os::unix::fs::MetadataExt;
            metadata.ino()
        },
        #[cfg(unix)]
        owner_uid: {
            use std::os::unix::fs::MetadataExt;
            metadata.uid()
        },
        #[cfg(unix)]
        mode: {
            use std::os::unix::fs::MetadataExt;
            metadata.mode() & 0o777
        },
    })
}

/// Reserve a process-private, kernel-owned global name for one deterministic
/// coordination key. Abstract Unix sockets have no filesystem entry for a
/// tool to unlink/rename, are unique across OS users, and disappear when the
/// last owning descriptor closes (including process crash). An existing bind
/// is only a contention fact; no bytes or peer identity are trusted.
#[cfg(target_os = "macos")]
fn macos_coordination_offset(namespace_key: &str) -> libc::off_t {
    let digest = Sha256::digest(namespace_key.as_bytes());
    let mut offset_bytes = [0_u8; 8];
    offset_bytes.copy_from_slice(&digest[..8]);
    (u64::from_be_bytes(offset_bytes) & i64::MAX as u64).max(1) as libc::off_t
}

#[cfg(target_os = "macos")]
fn macos_coordination_record_lock(offset: libc::off_t, lock_type: libc::c_short) -> libc::flock {
    libc::flock {
        l_start: offset,
        l_len: 1,
        l_pid: 0,
        l_type: lock_type,
        l_whence: libc::SEEK_SET as libc::c_short,
    }
}

fn try_acquire_kernel_coordination_namespace(
    namespace_key: &str,
) -> std::io::Result<Option<CrossProcessKernelLock>> {
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::FromRawFd;

        let raw_fd = unsafe {
            libc::socket(
                libc::AF_UNIX,
                libc::SOCK_DGRAM | libc::SOCK_CLOEXEC | libc::SOCK_NONBLOCK,
                0,
            )
        };
        if raw_fd < 0 {
            return Err(std::io::Error::last_os_error());
        }
        let fd = unsafe { std::os::fd::OwnedFd::from_raw_fd(raw_fd) };
        let name = namespace_key.as_bytes();
        let mut address = unsafe { std::mem::zeroed::<libc::sockaddr_un>() };
        address.sun_family = libc::AF_UNIX as libc::sa_family_t;
        if name.len().saturating_add(1) > address.sun_path.len() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "workspace coordination namespace name is too long",
            ));
        }
        // sun_path[0] == NUL selects Linux's abstract namespace. The name is
        // a fixed-domain SHA-256 digest and contains no caller-controlled NUL.
        for (slot, byte) in address.sun_path[1..].iter_mut().zip(name.iter().copied()) {
            *slot = byte as libc::c_char;
        }
        let address_len = std::mem::offset_of!(libc::sockaddr_un, sun_path)
            .saturating_add(1)
            .saturating_add(name.len());
        let result = unsafe {
            libc::bind(
                raw_fd,
                (&raw const address).cast::<libc::sockaddr>(),
                address_len as libc::socklen_t,
            )
        };
        if result == 0 {
            return Ok(Some(CrossProcessKernelLock { _fd: fd }));
        }
        let error = std::io::Error::last_os_error();
        if error.raw_os_error() == Some(libc::EADDRINUSE) {
            return Ok(None);
        }
        Err(error)
    }
    #[cfg(target_os = "macos")]
    {
        use std::os::fd::AsRawFd;
        use std::os::unix::fs::{MetadataExt, OpenOptionsExt};

        // Darwin has no abstract Unix-domain socket namespace. Instead, use
        // one byte in the stable root directory's vnode as a deterministic
        // kernel namespace. Admission first reserves the byte with a retained
        // OFD read lock, then probes for a hypothetical write lock. F_OFD_GETLK
        // ignores the calling open file description, but observes a competing
        // description's read lock. Therefore concurrent contenders may both
        // retreat, but cannot both be admitted; the outer acquisition loop uses
        // process-diverse jitter to restore liveness. OFD locks are descriptor-
        // scoped and disappear on close or process crash.
        let root = stable_coordination_root().ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "trusted macOS workspace coordination root is unavailable",
            )
        })?;
        let mut options = fs::OpenOptions::new();
        options
            .read(true)
            .custom_flags(libc::O_CLOEXEC | libc::O_DIRECTORY);
        let file = options.open(&root)?;
        let metadata = file.metadata()?;
        if !trusted_sticky_coordination_root(&metadata) || metadata.nlink() == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "trusted macOS workspace coordination root changed during admission",
            ));
        }

        let offset = macos_coordination_offset(namespace_key);
        let mut reservation =
            macos_coordination_record_lock(offset, libc::F_RDLCK as libc::c_short);
        if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_OFD_SETLK, &raw mut reservation) } < 0 {
            let error = std::io::Error::last_os_error();
            if error.kind() == std::io::ErrorKind::WouldBlock {
                return Ok(None);
            }
            return Err(error);
        }

        let mut probe = macos_coordination_record_lock(offset, libc::F_WRLCK as libc::c_short);
        if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_OFD_GETLK, &raw mut probe) } < 0 {
            return Err(std::io::Error::last_os_error());
        }
        if probe.l_type != libc::F_UNLCK as libc::c_short {
            return Ok(None);
        }
        Ok(Some(CrossProcessKernelLock {
            _coordination_root: file,
        }))
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = namespace_key;
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "kernel workspace coordination namespace is unavailable",
        ))
    }
}

fn kernel_coordination_retry_delay() -> Duration {
    #[cfg(target_os = "macos")]
    {
        static SEQUENCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        // This only breaks lock-step contender retries; no authority or
        // cryptographic decision depends on the mixed value being unpredictable.
        let sequence = SEQUENCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut mixed =
            sequence ^ u64::from(std::process::id()).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        mixed ^= mixed >> 31;
        Duration::from_micros(1_000 + mixed % 9_000)
    }
    #[cfg(not(target_os = "macos"))]
    {
        Duration::from_millis(5)
    }
}

fn try_lock_coordination_file(
    file: &std::fs::File,
    mode: CrossProcessLockMode,
) -> std::io::Result<bool> {
    let result = match mode {
        CrossProcessLockMode::Exclusive => fs2::FileExt::try_lock_exclusive(file),
    };
    match result {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => Ok(false),
        Err(error) => Err(error),
    }
}

async fn acquire_cross_process_lock_async(
    specification: CoordinationLockSpec,
    mode: CrossProcessLockMode,
    cancel_token: Option<&CancellationToken>,
    max_wait: Duration,
) -> Option<CrossProcessFileLock> {
    let deadline = tokio::time::Instant::now() + max_wait;
    let kernel_namespace = loop {
        if cancel_token.is_some_and(CancellationToken::is_cancelled)
            || tokio::time::Instant::now() >= deadline
        {
            return None;
        }
        match try_acquire_kernel_coordination_namespace(&specification.kernel_namespace_key) {
            Ok(Some(namespace)) => break namespace,
            Ok(None) => {}
            Err(_) => return None,
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let delay = tokio::time::sleep(remaining.min(kernel_coordination_retry_delay()));
        tokio::pin!(delay);
        if let Some(cancel_token) = cancel_token {
            tokio::select! {
                biased;
                _ = cancel_token.cancelled() => return None,
                _ = &mut delay => {},
            }
        } else {
            delay.await;
        }
    };
    let file = open_coordination_lock(&specification.witness_path)?;
    loop {
        if cancel_token.is_some_and(CancellationToken::is_cancelled)
            || tokio::time::Instant::now() >= deadline
        {
            return None;
        }
        match try_lock_coordination_file(&file, mode) {
            Ok(true) => {
                if cancel_token.is_some_and(CancellationToken::is_cancelled)
                    || tokio::time::Instant::now() >= deadline
                {
                    let _ = fs2::FileExt::unlock(&file);
                    return None;
                }
                return locked_coordination_file(
                    file,
                    specification.witness_path,
                    kernel_namespace,
                );
            }
            Ok(false) => {}
            Err(_) => return None,
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let delay = tokio::time::sleep(remaining.min(Duration::from_millis(5)));
        tokio::pin!(delay);
        if let Some(cancel_token) = cancel_token {
            tokio::select! {
                biased;
                _ = cancel_token.cancelled() => return None,
                _ = &mut delay => {},
            }
        } else {
            delay.await;
        }
    }
}

/// Acquire the per-workspace lease without allowing queueing to outlive the
/// caller's cancellation/deadline. Failures retain their typed admission reason;
/// callers must return an error rather than executing unobserved.
pub async fn acquire_workspace_observation_lease_with_options(
    workspace_root: &Path,
    cancel_token: Option<&CancellationToken>,
    max_wait: Duration,
) -> Result<WorkspaceObservationLease, WorkspaceLeaseFailure> {
    acquire_workspace_lease_async(workspace_root, &[], cancel_token, max_wait, false).await
}

/// Serialize a typed workspace mutation against Bash observation windows.
///
/// Top-level typed, Bash, and `run_script` writers all take this same
/// exclusive generation. Authenticated `run_script` RPC callbacks are the
/// sole re-entrant route and deliberately skip acquisition at their executor
/// boundary, relying on the still-live parent lease.
pub async fn acquire_workspace_mutation_lease_with_options(
    workspace_root: &Path,
    cancel_token: Option<&CancellationToken>,
    max_wait: Duration,
) -> Result<WorkspaceObservationLease, WorkspaceLeaseFailure> {
    acquire_workspace_lease_async(workspace_root, &[], cancel_token, max_wait, false).await
}

/// Bind additional writable roots while serializing the primary workspace.
pub async fn acquire_workspace_mutation_lease_with_paths(
    workspace_root: &Path,
    additional_roots: &[PathBuf],
    cancel_token: Option<&CancellationToken>,
    max_wait: Duration,
) -> Result<WorkspaceObservationLease, WorkspaceLeaseFailure> {
    acquire_workspace_lease_async(
        workspace_root,
        additional_roots,
        cancel_token,
        max_wait,
        false,
    )
    .await
}

/// Acquire a checkout while its caller holds the repository lease.
pub async fn acquire_workspace_mutation_lease_with_parent(
    workspace_root: &Path,
    parent: &WorkspaceObservationLease,
    cancel_token: Option<&CancellationToken>,
    max_wait: Duration,
) -> Result<WorkspaceObservationLease, WorkspaceLeaseFailure> {
    if !parent.coordination_integrity_valid() {
        return Err(WorkspaceLeaseFailure::BindingUnavailable);
    }
    let canonical = workspace_root
        .canonicalize()
        .map_err(|_| WorkspaceLeaseFailure::BindingUnavailable)?;
    let parent_root = &parent.binding_identity.canonical;
    if canonical == *parent_root {
        return Err(WorkspaceLeaseFailure::Contended);
    }
    let mut lease =
        acquire_workspace_lease_async(workspace_root, &[], cancel_token, max_wait, false).await?;
    if !parent.coordination_integrity_valid() || lease.binding_identity.canonical != canonical {
        return Err(WorkspaceLeaseFailure::BindingUnavailable);
    }
    if canonical.starts_with(parent_root) {
        lease
            .attributions
            .extend(parent.attributions.iter().cloned());
    }
    Ok(lease)
}

/// Capture the generation before asking the user; no lock is held while they
/// decide. Confirmation applies only to the same workspace generation.
pub struct WorkspaceRecovery {
    root: PathBuf,
    binding: WorkspaceBindingIdentity,
    attribution: WorkspaceAttributionState,
    epoch: u64,
    markers: Vec<UnsettledMarkerSnapshot>,
}

struct UnsettledMarkerSnapshot {
    path: PathBuf,
    identity: Option<WorkspacePathIdentity>,
    incidents: Vec<WorkspacePathIdentity>,
}

impl WorkspaceRecovery {
    /// Whether the directory shown to the user is still the same directory.
    pub fn binding_is_unchanged(&self) -> bool {
        self.binding.is_unchanged()
    }

    pub fn ownership_is_unsettled(&self) -> bool {
        self.attribution
            .state
            .ownership_unsettled
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// The caller confirms that the old work has stopped. This is an explicit
    /// recovery decision, not proof that unrelated external processes stopped.
    pub async fn confirm(self) -> Result<(), String> {
        let lease = acquire_workspace_recovery_lease(&self.root, &self.attribution).await?;
        tokio::task::spawn_blocking(move || {
            let Self {
                binding,
                attribution,
                epoch,
                markers,
                ..
            } = self;
            if !binding.is_unchanged()
                || !lease.coordination_integrity_valid()
                || attribution
                    .state
                    .epoch
                    .load(std::sync::atomic::Ordering::Acquire)
                    != epoch
            {
                return Err("workspace changed during confirmation; retry".into());
            }
            let canonical_digest = coordination_key_digest(&binding.canonical);
            for marker in &markers {
                let Some(identity) = &marker.identity else {
                    if fs::symlink_metadata(&marker.path).is_ok() {
                        return Err("workspace activity changed during confirmation; retry".into());
                    }
                    continue;
                };
                if !identity.is_unchanged() {
                    return Err("workspace activity changed during confirmation; retry".into());
                }
                // Keep the directory: creating a new incident is then atomic
                // with respect to a concurrent confirmation of older incidents.
                match fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(marker.path.join(".cleared"))
                {
                    Ok(_) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
                    Err(error) => return Err(format!("could not clear workspace fence: {error}")),
                }
                for incident in &marker.incidents {
                    let name = incident.path.file_name().and_then(|name| name.to_str());
                    let Some((digest, _)) = name.and_then(incident_identity) else {
                        return Err("invalid workspace incident".into());
                    };
                    // A retargeted alias may still refer to a different
                    // workspace. Confirming this workspace cannot settle it.
                    if digest != canonical_digest {
                        continue;
                    }
                    if !incident.is_unchanged() {
                        return Err("workspace activity changed during confirmation; retry".into());
                    }
                    let (mut file, _) = open_incident(&incident.path, true).map_err(|error| {
                        if error.kind() == std::io::ErrorKind::PermissionDenied {
                            "The system user who started the earlier work must confirm it stopped, or ask the host administrator for help.".to_string()
                        } else {
                            format!("could not confirm workspace incident: {error}")
                        }
                    })?;
                    if !incident.matches_metadata(&file.metadata().map_err(|error| error.to_string())?) {
                        return Err("workspace activity changed during confirmation; retry".into());
                    }
                    file.seek(SeekFrom::Start(0)).and_then(|_| file.write_all(b"C")).and_then(|_| file.sync_all()).map_err(|error| format!("could not confirm workspace incident: {error}"))?;
                    if !incident.is_unchanged() {
                        return Err("workspace activity changed during confirmation; retry".into());
                    }
                    match fs::remove_file(&incident.path) {
                        Ok(()) => {}
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                        Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied => {
                            return Err("The system user who started the earlier work must confirm it stopped, or ask the host administrator for help.".into());
                        }
                        Err(error) => return Err(format!("could not clear workspace fence: {error}")),
                    }
                }
            }
            if attribution
                .aliases
                .iter()
                .any(|key| ownership_unsettled_marker_exists(key))
            {
                return Err("workspace activity changed during confirmation; retry".into());
            }
            if !lease.coordination_integrity_valid() {
                attribution.mark_unsettled();
                return Err("workspace changed during confirmation".into());
            }
            attribution.clear_after_confirmation();
            if !lease.coordination_integrity_valid() {
                attribution.mark_unsettled();
                return Err("workspace changed during confirmation".into());
            }
            Ok(())
        })
        .await
        .map_err(|error| format!("workspace confirmation failed: {error}"))?
    }
}

async fn acquire_workspace_recovery_lease(
    workspace_root: &Path,
    attribution: &WorkspaceAttributionState,
) -> Result<WorkspaceObservationLease, String> {
    let lease =
        acquire_workspace_lease_async(workspace_root, &[], None, Duration::from_secs(5), true)
            .await
            .map_err(|error| format!("workspace is unavailable: {error}"))?;
    if !Arc::ptr_eq(&attribution.state, &lease.writer_state)
        || !attribution
            .aliases
            .contains(&lease.binding_identity.canonical)
        || !lease.coordination_integrity_valid()
    {
        return Err("workspace changed before confirmation".into());
    }
    Ok(lease)
}

pub async fn begin_workspace_recovery(workspace_root: &Path) -> Result<WorkspaceRecovery, String> {
    let attribution =
        WorkspaceAttributionState::capture(workspace_root).ok_or("workspace is unavailable")?;
    let lease = acquire_workspace_recovery_lease(workspace_root, &attribution).await?;
    let binding = lease.binding_identity.clone();
    let epoch = attribution
        .state
        .epoch
        .load(std::sync::atomic::Ordering::Acquire);
    let markers = attribution
        .aliases
        .iter()
        .map(|key| {
            let path = ownership_unsettled_marker_path(key)
                .ok_or_else(|| "workspace coordination is unavailable".to_string())?;
            snapshot_unsettled_marker(path)
        })
        .collect::<Result<Vec<_>, String>>()?;
    drop(lease);
    Ok(WorkspaceRecovery {
        root: workspace_root.to_path_buf(),
        binding,
        attribution,
        epoch,
        markers,
    })
}

fn snapshot_unsettled_marker(path: PathBuf) -> Result<UnsettledMarkerSnapshot, String> {
    let metadata = match fs::symlink_metadata(&path) {
        Ok(metadata) if metadata.is_dir() => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(UnsettledMarkerSnapshot {
                path,
                identity: None,
                incidents: Vec::new(),
            });
        }
        _ => return Err("invalid workspace fence".into()),
    };
    let _ = metadata;
    let identity = WorkspacePathIdentity::capture(path.clone())
        .ok_or_else(|| "workspace fence changed during recovery".to_string())?;
    let incidents = fs::read_dir(&path)
        .map_err(|error| format!("cannot read workspace fence: {error}"))?
        .filter_map(|entry| match entry {
            Ok(entry) if entry.file_name() == ".cleared" => None,
            Ok(entry) => Some(
                WorkspacePathIdentity::capture(entry.path())
                    .ok_or_else(|| "workspace incident changed during recovery".to_string()),
            ),
            Err(error) => Some(Err(format!("cannot read workspace fence: {error}"))),
        })
        .collect::<Result<Vec<_>, _>>()?;
    if !identity.is_unchanged() {
        return Err("workspace fence changed during recovery".into());
    }
    Ok(UnsettledMarkerSnapshot {
        path,
        identity: Some(identity),
        incidents,
    })
}

/// Clear an unsettled owner only after the caller confirms that work stopped.
pub async fn confirm_workspace_stopped(workspace_root: &Path) -> Result<(), String> {
    begin_workspace_recovery(workspace_root)
        .await?
        .confirm()
        .await
}

async fn acquire_workspace_lease_async(
    workspace_root: &Path,
    additional_roots: &[PathBuf],
    cancel_token: Option<&CancellationToken>,
    max_wait: Duration,
    recovery: bool,
) -> Result<WorkspaceObservationLease, WorkspaceLeaseFailure> {
    let deadline = tokio::time::Instant::now() + max_wait;
    wait_for_workspace_lease_capacity(workspace_root, cancel_token, deadline, || {
        acquire_workspace_lease_attempt(
            workspace_root,
            additional_roots,
            cancel_token,
            deadline,
            recovery,
        )
    })
    .await
}

/// Keep the most recent observed capacity refusal while a bounded retry is
/// pending. A later deadline-only contention classification is not new
/// evidence that workspace contention caused the original admission failure.
async fn wait_for_workspace_lease_capacity<T, F, Fut>(
    workspace_root: &Path,
    cancel_token: Option<&CancellationToken>,
    deadline: tokio::time::Instant,
    mut attempt: F,
) -> Result<T, WorkspaceLeaseFailure>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, WorkspaceLeaseFailure>>,
{
    let mut last_capacity_failure = None;
    loop {
        let failure = match attempt().await {
            Ok(lease) => return Ok(lease),
            Err(WorkspaceLeaseFailure::Contended) if tokio::time::Instant::now() >= deadline => {
                last_capacity_failure.unwrap_or(WorkspaceLeaseFailure::Contended)
            }
            Err(failure) => failure,
        };
        if !failure.transient_capacity() || tokio::time::Instant::now() >= deadline {
            if matches!(failure, WorkspaceLeaseFailure::WatcherCapacity { .. }) {
                tracing::warn!(workspace_root = %workspace_root.display(), %failure,
                    "workspace watcher capacity refused receipt authority after admission wait");
            }
            return Err(failure);
        }
        last_capacity_failure = Some(failure);
        // An attempt has already released its locks. Capacity may
        // belong to another workspace; wait within this same caller budget.
        let delay = tokio::time::sleep(
            deadline
                .saturating_duration_since(tokio::time::Instant::now())
                .min(Duration::from_millis(5)),
        );
        tokio::pin!(delay);
        if let Some(cancel) = cancel_token {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(WorkspaceLeaseFailure::Cancelled),
                _ = &mut delay => {},
            }
        } else {
            delay.await;
        }
        if tokio::time::Instant::now() >= deadline {
            tracing::warn!(workspace_root = %workspace_root.display(), %failure,
                "workspace watcher capacity refused receipt authority after admission wait");
            return Err(failure);
        }
    }
}

async fn acquire_workspace_lease_attempt(
    workspace_root: &Path,
    additional_roots: &[PathBuf],
    cancel_token: Option<&CancellationToken>,
    deadline: tokio::time::Instant,
    recovery: bool,
) -> Result<WorkspaceObservationLease, WorkspaceLeaseFailure> {
    validate_workspace_coordination_host()?;
    let writer_state =
        writer_epoch_state(workspace_root).ok_or(WorkspaceLeaseFailure::BindingUnavailable)?;
    if !recovery
        && writer_state
            .ownership_unsettled
            .load(std::sync::atomic::Ordering::Acquire)
    {
        return Err(WorkspaceLeaseFailure::OwnershipUnsettled);
    }
    let (lock_specifications, binding_identity) =
        workspace_coordination_lock_specs(workspace_root, CoordinationLockKind::Observation)
            .ok_or(WorkspaceLeaseFailure::BindingUnavailable)?;
    let trusted_coordination_root =
        stable_coordination_root().ok_or(WorkspaceLeaseFailure::CoordinationHostUnsupported)?;
    // Additional roots are bound for attribution, but they are not locks.
    // Shared paths can be changed by other writers, so they cannot provide
    // exclusive evidence about a particular invocation.
    let mut tree_roots = vec![workspace_root.to_path_buf()];
    let mut additional_bindings = Vec::new();
    for path in additional_roots {
        let metadata = fs::metadata(path).map_err(|_| WorkspaceLeaseFailure::BindingUnavailable)?;
        let scope = if metadata.is_dir() {
            path.as_path()
        } else if metadata.is_file() {
            path.parent()
                .ok_or(WorkspaceLeaseFailure::BindingUnavailable)?
        } else {
            return Err(WorkspaceLeaseFailure::BindingUnavailable);
        };
        let binding = WorkspaceBindingIdentity::capture(scope)
            .ok_or(WorkspaceLeaseFailure::BindingUnavailable)?;
        tree_roots.push(scope.to_path_buf());
        additional_bindings.push(binding);
    }
    let attributions = tree_roots
        .iter()
        .map(|root| {
            WorkspaceAttributionState::capture(root)
                .ok_or(WorkspaceLeaseFailure::BindingUnavailable)
        })
        .collect::<Result<Vec<_>, _>>()?;
    if !recovery
        && attributions.iter().any(|attribution| {
            attribution
                .state
                .ownership_unsettled
                .load(std::sync::atomic::Ordering::Acquire)
        })
    {
        return Err(WorkspaceLeaseFailure::OwnershipUnsettled);
    }
    let mut locks = Vec::with_capacity(lock_specifications.len());
    for specification in lock_specifications {
        let lock = acquire_cross_process_lock_async(
            specification,
            CrossProcessLockMode::Exclusive,
            cancel_token,
            deadline.saturating_duration_since(tokio::time::Instant::now()),
        )
        .await;
        let Some(lock) = lock else {
            return Err(
                if cancel_token.is_some_and(CancellationToken::is_cancelled) {
                    WorkspaceLeaseFailure::Cancelled
                } else {
                    classify_workspace_lease_failure(workspace_root)
                },
            );
        };
        locks.push(lock);
    }
    let mut watched = std::collections::HashSet::new();
    let watch_binding_paths = std::iter::once(&binding_identity)
        .chain(additional_bindings.iter())
        .flat_map(|binding| binding.path_components.iter())
        // The stable root and its ancestors are privileged host namespace.
        // Watching `/tmp` itself would let unrelated users' traffic revoke
        // every active lease.
        .filter(|identity| !trusted_coordination_root.starts_with(&identity.path))
        .filter(|identity| watched.insert(identity.path.clone()))
        .cloned()
        .collect::<Vec<_>>();
    let watcher_cancel = cancel_token.cloned();
    let tamper_watch = tokio::task::spawn_blocking(move || {
        let tamper_watch =
            GenerationTamperWatch::arm(&locks, watch_binding_paths, watcher_cancel.as_ref())?;
        if !tamper_watch.is_untampered() {
            return Err(std::io::Error::other(
                "workspace generation watcher was revoked before admission completed",
            ));
        }
        Ok((tamper_watch, locks))
    })
    .await;
    let (tamper_watch, locks) = match tamper_watch {
        Ok(Ok(result)) => result,
        Ok(Err(error)) => {
            let failure = WorkspaceLeaseFailure::from_watch_error(&error);
            if !failure.transient_capacity() && failure != WorkspaceLeaseFailure::Contended {
                tracing::warn!(
                workspace_root = %workspace_root.display(),
                error = %error,
                "workspace generation watcher refused receipt authority"
                );
            }
            return Err(failure);
        }
        Err(error) => {
            tracing::warn!(
                workspace_root = %workspace_root.display(),
                error = %error,
                "workspace generation watcher worker join failed; no receipt authority granted"
            );
            return Err(WorkspaceLeaseFailure::WatcherUnavailable);
        }
    };
    let binding_unchanged = binding_identity.is_unchanged()
        && additional_bindings
            .iter()
            .all(WorkspaceBindingIdentity::is_unchanged);
    // A different process can install a fence while this caller waits for
    // the lease, so refresh the durable fact before granting authority.
    for attribution in &attributions {
        hydrate_persistent_ownership_quarantine(&attribution.state, &attribution.aliases);
    }
    let ownership_unsettled = attributions.iter().any(|attribution| {
        attribution
            .state
            .ownership_unsettled
            .load(std::sync::atomic::Ordering::Acquire)
    });
    if !binding_unchanged || (!recovery && ownership_unsettled) {
        return Err(if !recovery && ownership_unsettled {
            WorkspaceLeaseFailure::OwnershipUnsettled
        } else {
            WorkspaceLeaseFailure::BindingUnavailable
        });
    }
    Ok(WorkspaceObservationLease {
        locks,
        binding_identity,
        additional_bindings,
        attributions,
        writer_state,
        tamper_watch,
    })
}

/// Validate the executor-owned receipt before projecting it into a completion
/// obligation.  The boolean/scope fields are intentionally not sufficient:
/// callers must have the schema and provenance marker as well, otherwise a
/// tool or model could self-report a mutation through ordinary metadata.
pub fn is_changed_receipt(receipt: &serde_json::Value) -> bool {
    let ownership_valid = matches!(
        receipt.get("ownership").and_then(serde_json::Value::as_str),
        Some(
            INVOCATION_CGROUP_OWNERSHIP
                | INVOCATION_SUPERVISOR_OWNERSHIP
                | FOREGROUND_PROCESS_GROUP_OWNERSHIP
        )
    );
    ownership_valid
        && receipt.get("schema").and_then(serde_json::Value::as_str)
            == Some("workspace_mutation_receipt.v1")
        && receipt.get("source").and_then(serde_json::Value::as_str)
            == Some("post_execution_fingerprint")
        && receipt.get("scope").and_then(serde_json::Value::as_str) == Some(BOUND_WORKSPACE_SCOPE)
        && receipt.get("changed").and_then(serde_json::Value::as_bool) == Some(true)
}

/// Whether a changed receipt came from an authoritative invocation owner.
/// Both a delegated cgroup and an invocation-private subreaper prove their
/// complete descendant set empty; a foreground process group does not.
pub fn is_authoritative_changed_receipt(receipt: &serde_json::Value) -> bool {
    is_changed_receipt(receipt)
        && matches!(
            receipt.get("ownership").and_then(serde_json::Value::as_str),
            Some(INVOCATION_CGROUP_OWNERSHIP | INVOCATION_SUPERVISOR_OWNERSHIP)
        )
}

/// A foreground process-group receipt is useful evidence about the state seen
/// at the end of one call, but it is not a durable ownership proof: a child
/// can create a new session and write after the leader's process group exits.
/// Consumers on another process (notably the server receiving an Edge result)
/// must derive the same sticky quarantine from the receipt itself rather than
/// relying on the producer's process-local registry.
pub fn is_weak_changed_receipt(receipt: &serde_json::Value) -> bool {
    is_changed_receipt(receipt)
        && receipt.get("ownership").and_then(serde_json::Value::as_str)
            == Some(FOREGROUND_PROCESS_GROUP_OWNERSHIP)
}

#[derive(Debug, Clone)]
pub struct WorkspaceFingerprint {
    digest: u64,
    writer_state: Arc<WriterEpochState>,
    writer_epoch: u64,
    writer_active: usize,
}

/// Result of comparing two executor-owned workspace snapshots.
///
/// `Unknown` is intentionally distinct from `Unchanged`: a missing postimage,
/// a different writer state, or an epoch transition means the interval cannot
/// be attributed to the invocation that captured the snapshots. Callers that
/// mint a no-change receipt must accept only `Unchanged`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkspaceFingerprintComparison {
    Changed,
    Unchanged,
    Unknown,
}

fn observation_root_digest(root: &Path) -> String {
    hex::encode(Sha256::digest(root.as_os_str().as_encoded_bytes()))
}

impl WorkspaceFingerprint {
    /// Capture a bounded fingerprint for `root`.
    ///
    /// Git status is the fast path and reports tracked/untracked workspace
    /// changes without walking file contents.  Non-git workspaces use a
    /// bounded metadata manifest.  If the manifest exceeds its bound or any
    /// required metadata cannot be read, return `None`.
    pub fn capture(root: &Path) -> Option<Self> {
        let root = root.canonicalize().ok()?;
        let writer_state = writer_epoch_state(&root)?;
        let epoch_before = writer_state
            .epoch
            .load(std::sync::atomic::Ordering::Acquire);
        let active_before = writer_state
            .active
            .load(std::sync::atomic::Ordering::Acquire);
        let quarantined_before = writer_state
            .quarantined
            .load(std::sync::atomic::Ordering::Acquire);
        // A recursive/typed writer already in flight makes the snapshot
        // ambiguous.  Do not sample a half-written tree and later attribute
        // it to the surrounding Bash call.
        if quarantined_before {
            return None;
        }
        if active_before != 0 {
            return None;
        }
        let digest = match git_status_fingerprint(&root) {
            GitFingerprint::Captured(digest) => Some(digest),
            // Do not retry an over-limit/ambiguous Git workspace with a
            // second full manifest: that only blocks the executor again and
            // still cannot produce trustworthy evidence.
            GitFingerprint::Unknown => None,
            GitFingerprint::UseManifest => manifest_fingerprint(&root),
        }?;
        let epoch_after = writer_state
            .epoch
            .load(std::sync::atomic::Ordering::Acquire);
        let active_after = writer_state
            .active
            .load(std::sync::atomic::Ordering::Acquire);
        let quarantined_after = writer_state
            .quarantined
            .load(std::sync::atomic::Ordering::Acquire);
        // The writer may have started and finished while the bounded probe
        // was running.  An epoch or active-count change makes this sample
        // un-attributable; fail closed instead of producing a false receipt.
        if quarantined_after {
            return None;
        }
        if epoch_before != epoch_after || active_before != active_after || active_after != 0 {
            return None;
        }
        Some(Self {
            digest,
            writer_state,
            writer_epoch: epoch_after,
            writer_active: active_after,
        })
    }

    pub fn compare_with(&self, after: Option<&Self>) -> WorkspaceFingerprintComparison {
        let Some(after) = after else {
            return WorkspaceFingerprintComparison::Unknown;
        };
        // A recursive writer may change bytes and then restore them, so a
        // generation mismatch is not positive evidence for Bash.  The
        // entire pre/post interval is simply un-attributable whenever a
        // writer was active or its generation changed.
        if !Arc::ptr_eq(&self.writer_state, &after.writer_state)
            || self.writer_active != 0
            || after.writer_active != 0
            || self.writer_epoch != after.writer_epoch
        {
            return WorkspaceFingerprintComparison::Unknown;
        }
        if self.digest == after.digest {
            WorkspaceFingerprintComparison::Unchanged
        } else {
            WorkspaceFingerprintComparison::Changed
        }
    }

    pub fn changed_from(&self, after: Option<Self>) -> bool {
        matches!(
            self.compare_with(after.as_ref()),
            WorkspaceFingerprintComparison::Changed
        )
    }
}

enum GitFingerprint {
    Captured(u64),
    /// Git is unavailable/non-local to the bound root, or a parent ignore
    /// rule represented the entire bound root by an ignored ancestor entry.
    /// In either case the bounded root-local manifest is authoritative.
    UseManifest,
    Unknown,
}

struct BoundedCommandOutput {
    success: bool,
    stdout: Vec<u8>,
}

/// Run a metadata probe with both a byte cap and a wall-clock deadline.
/// `Command::output()` is intentionally avoided: it buffers an unbounded
/// child stdout before the caller can inspect the size, which would let a
/// large repository hold the workspace lease indefinitely.
fn run_bounded_probe(
    mut command: Command,
    max_stdout_bytes: usize,
    timeout: Duration,
) -> Option<BoundedCommandOutput> {
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        command.process_group(0);
    }
    command.stdout(Stdio::piped()).stderr(Stdio::null());
    let mut child = match command.spawn() {
        Ok(child) => child,
        // A minimal agent image may not contain Git at all.  That is a
        // normal non-Git workspace, so let the caller use the bounded
        // manifest fallback.  Timeouts, output overflow, and other spawn
        // failures remain `None` (ambiguous) and fail closed.
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Some(BoundedCommandOutput {
                success: false,
                stdout: Vec::new(),
            });
        }
        Err(_) => return None,
    };
    let Some(stdout) = child.stdout.take() else {
        terminate_probe_child(&mut child);
        return None;
    };
    let (sender, receiver) = mpsc::channel();
    let reader = thread::spawn(move || {
        let mut bytes = Vec::with_capacity(max_stdout_bytes.min(64 * 1024));
        let mut limited = stdout.take(max_stdout_bytes.saturating_add(1) as u64);
        let result = limited
            .read_to_end(&mut bytes)
            .ok()
            .and_then(|_| (bytes.len() <= max_stdout_bytes).then_some(bytes));
        let _ = sender.send(result);
    });

    let started = Instant::now();
    loop {
        if let Ok(bytes) = receiver.try_recv() {
            if bytes.is_none() {
                terminate_probe_child(&mut child);
                let _ = reader.join();
                return None;
            }
            let status = loop {
                if let Ok(Some(status)) = child.try_wait() {
                    break status;
                }
                if started.elapsed() >= timeout {
                    terminate_probe_child(&mut child);
                    let _ = reader.join();
                    return None;
                }
                thread::sleep(Duration::from_millis(5));
            };
            let _ = reader.join();
            return Some(BoundedCommandOutput {
                success: status.success(),
                stdout: bytes?,
            });
        }
        if started.elapsed() >= timeout {
            terminate_probe_child(&mut child);
            let _ = reader.join();
            return None;
        }
        if let Ok(Some(status)) = child.try_wait() {
            let bytes = match receiver.recv_timeout(Duration::from_millis(50)) {
                Ok(Some(bytes)) => bytes,
                _ => {
                    // A child can exit while a descendant keeps stdout open.
                    // Do not let the reader thread (and therefore the lease)
                    // wait forever on that inherited pipe.
                    terminate_probe_child(&mut child);
                    let _ = reader.join();
                    return None;
                }
            };
            let _ = reader.join();
            return Some(BoundedCommandOutput {
                success: status.success(),
                stdout: bytes,
            });
        }
        thread::sleep(Duration::from_millis(5));
    }
}

fn terminate_probe_child(child: &mut Child) {
    #[cfg(unix)]
    {
        let pid = child.id();
        if pid <= i32::MAX as u32 {
            let _ = nix::sys::signal::killpg(
                nix::unistd::Pid::from_raw(pid as i32),
                nix::sys::signal::Signal::SIGKILL,
            );
        }
    }
    let _ = child.kill();
    let _ = child.wait();
}

fn git_status_fingerprint(root: &Path) -> GitFingerprint {
    let Some(mut git_root_command) = hardened_git_command(root) else {
        // Git is optional in minimal agent images.  Falling back to the
        // bounded manifest is safe; it is materially different from
        // executing a program selected through the caller's PATH.
        return GitFingerprint::UseManifest;
    };
    git_root_command.args(["rev-parse", "--show-toplevel"]);
    let Some(git_root_output) =
        run_bounded_probe(git_root_command, 128 * 1024, FINGERPRINT_PROBE_TIMEOUT)
    else {
        return GitFingerprint::Unknown;
    };
    if !git_root_output.success {
        return GitFingerprint::UseManifest;
    }
    let Some(git_root) = String::from_utf8(git_root_output.stdout)
        .ok()
        .map(|path| Path::new(path.trim()).to_path_buf())
        .and_then(|path| path.canonicalize().ok())
    else {
        return GitFingerprint::Unknown;
    };
    if !root.starts_with(&git_root) {
        return GitFingerprint::Unknown;
    }
    let Ok(relative_root) = root.strip_prefix(&git_root) else {
        return GitFingerprint::Unknown;
    };
    let tree_spec = if relative_root.as_os_str().is_empty() {
        "HEAD^{tree}".to_string()
    } else {
        format!("HEAD:{}", relative_root.to_string_lossy())
    };
    let Some(mut tree_command) = hardened_git_command(root) else {
        return GitFingerprint::UseManifest;
    };
    tree_command.args(["rev-parse", &tree_spec]);
    let Some(tree_output) = run_bounded_probe(tree_command, 128 * 1024, FINGERPRINT_PROBE_TIMEOUT)
    else {
        return GitFingerprint::Unknown;
    };
    let tree_bytes = if tree_output.success {
        tree_output.stdout
    } else {
        // A repository can legitimately have no commit yet, or the bound
        // directory can exist only in the worktree and not in HEAD. Both are
        // deterministic baseline states, not probe failure.
        let Some(mut head_command) = hardened_git_command(root) else {
            return GitFingerprint::UseManifest;
        };
        head_command.args(["rev-parse", "--verify", "HEAD"]);
        let Some(head_output) =
            run_bounded_probe(head_command, 128 * 1024, FINGERPRINT_PROBE_TIMEOUT)
        else {
            return GitFingerprint::Unknown;
        };
        if head_output.success {
            b"astra-bound-subtree-missing-v1".to_vec()
        } else {
            b"astra-unborn-head-v1".to_vec()
        }
    };
    let Some(mut status_command) = hardened_git_command(root) else {
        return GitFingerprint::UseManifest;
    };
    status_command.args([
        "status",
        "--porcelain=v1",
        "-z",
        "--untracked-files=all",
        // `traditional` recursively expands every ignored build/cache
        // file.  `matching` keeps direct ignored files observable while
        // representing ignored directories as bounded entries; an
        // over-large/ambiguous result fails closed below.
        "--ignored=matching",
        "--",
        ".",
    ]);
    let Some(output) = run_bounded_probe(
        status_command,
        MAX_STATUS_OUTPUT_BYTES,
        FINGERPRINT_PROBE_TIMEOUT,
    ) else {
        return GitFingerprint::Unknown;
    };
    if !output.success {
        return GitFingerprint::Unknown;
    }
    let mut hasher = DefaultHasher::new();
    // A clean commit has no status entry. Include the bound subtree identity
    // so an opaque command that edits, commits, and leaves a clean worktree
    // still produces a delta; hashing the full repository tree would make a
    // sibling-only commit look like a change in a nested workspace.
    tree_bytes.hash(&mut hasher);
    // Status alone is insufficient for a pre-dirty workspace: changing a
    // file that was already marked `M` leaves the status bytes unchanged.
    // Hash the bounded content of every path reported by status so a generic
    // opaque writer still yields a delta without parsing its command text.
    let mut content_bytes = 0usize;
    let mut rename_target = false;
    let mut status_entries = 0usize;
    let mut ignored_entries = 0usize;
    for raw_path in output.stdout.split(|byte| *byte == 0) {
        if raw_path.is_empty() {
            continue;
        }
        status_entries = status_entries.saturating_add(1);
        if status_entries > MAX_STATUS_ENTRIES {
            return GitFingerprint::Unknown;
        }
        let (status, path_bytes) = if rename_target {
            rename_target = false;
            (b"rename_target".as_slice(), raw_path)
        } else if raw_path.len() >= 3 && raw_path[2] == b' ' {
            let status = &raw_path[..2];
            rename_target = matches!(status, b"R " | b" R" | b"C " | b" C");
            (status, &raw_path[3..])
        } else {
            (b"path".as_slice(), raw_path)
        };
        // Git's `-z` format preserves raw path bytes.  Do not lossy-decode a
        // non-UTF-8 name into a different path and then claim a trustworthy
        // receipt; an ambiguous path makes this whole fingerprint unknown.
        let Ok(path_text) = std::str::from_utf8(path_bytes) else {
            return GitFingerprint::Unknown;
        };
        let path = Path::new(path_text);
        if path.is_absolute()
            || path
                .components()
                .any(|component| matches!(component, std::path::Component::ParentDir))
        {
            return GitFingerprint::Unknown;
        }
        let path_from_git_root = git_root.join(path);
        let path_from_workspace = match path_from_git_root.strip_prefix(root) {
            Ok(path) => path,
            Err(_) if status == b"!!" && root.starts_with(&path_from_git_root) => {
                // A parent repository can collapse an ignored ancestor (for
                // example `target/`) even when Git was invoked from a deeper
                // bound workspace. That entry contains no root-local state,
                // so use the bounded manifest instead of claiming a stable
                // Git digest from evidence outside the workspace.
                return GitFingerprint::UseManifest;
            }
            Err(_) => {
                // `-- .` should never return an unrelated outside entry.
                // Treat that as ambiguous authority, not as ignorable noise.
                return GitFingerprint::Unknown;
            }
        };
        // Executor-owned coordination and Bash capture files must not
        // manufacture a user-workspace mutation receipt. Only their exact
        // top-level directories are excluded; nested names remain observable.
        if is_executor_owned_fingerprint_path(path_from_workspace) {
            continue;
        }
        status.hash(&mut hasher);
        path_from_workspace.to_string_lossy().hash(&mut hasher);
        // `--ignored=matching` reports ignored directories compactly. Expand
        // each one only within a deliberately smaller bound so a small
        // generated deliverable is observable while a large cache fails
        // closed instead of being silently treated as unchanged.
        let is_real_directory = fs::symlink_metadata(&path_from_git_root)
            .map(|metadata| metadata.is_dir() && !metadata.file_type().is_symlink())
            .unwrap_or(false);
        if status == b"!!" && is_real_directory {
            if !hash_ignored_directory(
                &git_root,
                &path_from_git_root,
                &mut hasher,
                &mut ignored_entries,
                &mut content_bytes,
            ) {
                return GitFingerprint::Unknown;
            }
            continue;
        }
        if hash_path_state(&path_from_git_root, &mut hasher, &mut content_bytes).is_none() {
            return GitFingerprint::Unknown;
        }
    }
    GitFingerprint::Captured(hasher.finish())
}

fn hash_ignored_directory(
    git_root: &Path,
    directory: &Path,
    hasher: &mut DefaultHasher,
    entries: &mut usize,
    content_bytes: &mut usize,
) -> bool {
    let mut children = Vec::new();
    let Ok(read_dir) = fs::read_dir(directory) else {
        return false;
    };
    for entry in read_dir {
        let Ok(entry) = entry else {
            return false;
        };
        *entries = entries.saturating_add(1);
        if *entries > MAX_IGNORED_ENTRIES {
            return false;
        }
        children.push(entry);
    }
    children.sort_by_key(|entry| entry.file_name());

    for entry in children {
        let path = entry.path();
        let Ok(relative) = path.strip_prefix(git_root) else {
            return false;
        };
        relative.to_string_lossy().hash(hasher);
        let Ok(metadata) = fs::symlink_metadata(&path) else {
            return false;
        };
        metadata.file_type().is_symlink().hash(hasher);
        metadata.is_dir().hash(hasher);
        metadata.len().hash(hasher);
        hash_permissions(&metadata, hasher);
        if metadata.file_type().is_symlink() {
            let Ok(target) = fs::read_link(&path) else {
                return false;
            };
            target.to_string_lossy().hash(hasher);
        } else if metadata.is_file() {
            let remaining = MAX_IGNORED_CONTENT_BYTES.saturating_sub(*content_bytes);
            if metadata.len() > remaining as u64 {
                return false;
            }
            let Ok(mut file) = crate::fs_ops::open_regular_file_with_metadata(&path, &metadata)
            else {
                return false;
            };
            let mut buffer = [0u8; 8192];
            loop {
                let Ok(read) = file.read(&mut buffer) else {
                    return false;
                };
                if read == 0 {
                    break;
                }
                buffer[..read].hash(hasher);
                *content_bytes = content_bytes.saturating_add(read);
                if *content_bytes > MAX_IGNORED_CONTENT_BYTES {
                    return false;
                }
            }
            let Ok(after) = fs::symlink_metadata(&path) else {
                return false;
            };
            if after.len() != metadata.len() {
                return false;
            }
        }
        if metadata.is_dir()
            && !hash_ignored_directory(git_root, &path, hasher, entries, content_bytes)
        {
            return false;
        }
    }
    true
}

/// Construct the read-only Git probe used by the observer.
///
/// Repository-local `core.fsmonitor` may point at an arbitrary executable.
/// The observer runs outside the tool sandbox, so allowing that hook here
/// would turn a metadata probe into host code execution. Disable hook-backed
/// acceleration and optional locks explicitly; the ordinary status result is
/// still bounded and any ambiguity fails closed.
fn hardened_git_command(root: &Path) -> Option<Command> {
    let program = trusted_git_program()?;
    let mut command = Command::new(program);
    command
        // Do not inherit PATH, HOME, GIT_* or loader/configuration variables
        // from the model-controlled tool environment.  In particular, a
        // workspace-local executable named `git` must never become the
        // observer's host process.
        .env_clear()
        .env("PATH", TRUSTED_GIT_PATH)
        .env("HOME", "/nonexistent")
        .env("LANG", "C")
        .env("LC_ALL", "C")
        .arg("-C")
        .arg(root)
        .arg("-c")
        .arg("core.fsmonitor=false")
        .arg("-c")
        .arg("core.untrackedCache=false")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_OPTIONAL_LOCKS", "0")
        .env("GIT_TERMINAL_PROMPT", "0");
    #[cfg(unix)]
    {
        // Do not inherit a user/global config that can add include files or
        // other process hooks to a probe running in a server host process.
        command
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_SYSTEM", "/dev/null");
    }
    Some(command)
}

/// Resolve Git only from administrator-owned system locations.  Looking it
/// up through PATH would let a task write `./git` (or a virtualenv shim) and
/// execute that file from the observer, which runs outside the tool sandbox.
fn trusted_git_program() -> Option<&'static Path> {
    #[cfg(unix)]
    const CANDIDATES: &[&str] = &["/usr/bin/git", "/bin/git", "/usr/local/bin/git"];
    #[cfg(windows)]
    const CANDIDATES: &[&str] = &[
        r"C:\Program Files\Git\cmd\git.exe",
        r"C:\Program Files\Git\bin\git.exe",
    ];
    #[cfg(not(any(unix, windows)))]
    const CANDIDATES: &[&str] = &[];

    CANDIDATES
        .iter()
        .map(Path::new)
        .find(|candidate| trusted_git_path(candidate))
}

/// The observer runs outside the tool sandbox, so a regular file at a fixed
/// path is not sufficient provenance: a group-writable `/usr/local/bin` (or a
/// writable parent) could still replace it between probes.  On Unix require a
/// root-owned, non-symlink binary and root-owned, non-group/other-writable
/// parent directories.  If the platform cannot prove this, the caller falls
/// back to the bounded manifest instead of executing an ambiguous helper.
fn trusted_git_path(candidate: &Path) -> bool {
    let Ok(metadata) = fs::symlink_metadata(candidate) else {
        return false;
    };
    if !metadata.is_file() || metadata.file_type().is_symlink() {
        return false;
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        if metadata.uid() != 0 || metadata.permissions().mode() & 0o022 != 0 {
            return false;
        }
        let mut parent = candidate.parent();
        while let Some(path) = parent {
            let Ok(parent_meta) = fs::symlink_metadata(path) else {
                return false;
            };
            if !parent_meta.is_dir()
                || parent_meta.file_type().is_symlink()
                || parent_meta.uid() != 0
                || parent_meta.permissions().mode() & 0o022 != 0
            {
                return false;
            }
            if path == Path::new("/") {
                break;
            }
            parent = path.parent();
        }
    }

    // Windows candidates are already restricted to administrator-managed
    // installation roots.  ACL inspection is platform-specific and is not
    // available through std::fs; a symlink-free regular file is the strongest
    // portable check, while failure still falls back safely above.
    true
}

fn hash_path_state(
    path: &Path,
    hasher: &mut DefaultHasher,
    content_bytes: &mut usize,
) -> Option<()> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            "missing".hash(hasher);
            return Some(());
        }
        Err(_) => return None,
    };
    metadata.file_type().is_symlink().hash(hasher);
    metadata.is_dir().hash(hasher);
    metadata.len().hash(hasher);
    hash_permissions(&metadata, hasher);
    if metadata.file_type().is_symlink() {
        fs::read_link(path).ok()?.to_string_lossy().hash(hasher);
    }
    if metadata.is_file() {
        let remaining = MAX_STATUS_CONTENT_BYTES.saturating_sub(*content_bytes);
        if metadata.len() > remaining as u64 {
            return None;
        }
        let mut file = crate::fs_ops::open_regular_file_with_metadata(path, &metadata).ok()?;
        let mut buffer = [0u8; 8192];
        loop {
            let read = file.read(&mut buffer).ok()?;
            if read == 0 {
                break;
            }
            buffer[..read].hash(hasher);
            *content_bytes = (*content_bytes).saturating_add(read);
            if *content_bytes > MAX_STATUS_CONTENT_BYTES {
                return None;
            }
        }
        let after = fs::symlink_metadata(path).ok()?;
        if after.len() != metadata.len() {
            return None;
        }
    }
    Some(())
}

fn manifest_fingerprint(root: &Path) -> Option<u64> {
    let mut hasher = DefaultHasher::new();
    let mut entries = 0usize;
    let mut content_bytes = 0usize;
    walk_manifest(root, root, &mut hasher, &mut entries, &mut content_bytes)
        .then_some(hasher.finish())
}

fn walk_manifest(
    root: &Path,
    directory: &Path,
    hasher: &mut DefaultHasher,
    entries: &mut usize,
    content_bytes: &mut usize,
) -> bool {
    let Ok(entries_in_directory) = fs::read_dir(directory) else {
        return false;
    };
    let mut children = Vec::new();
    for entry in entries_in_directory {
        let Ok(entry) = entry else {
            return false;
        };
        *entries = entries.saturating_add(1);
        if *entries > MAX_MANIFEST_ENTRIES {
            return false;
        }
        children.push(entry);
    }
    children.sort_by_key(|entry| entry.file_name());

    for entry in children {
        if entry.file_name() == ".git" {
            continue;
        }
        let path = entry.path();
        let Some(relative) = path.strip_prefix(root).ok() else {
            return false;
        };
        if is_executor_owned_fingerprint_path(relative) {
            continue;
        }
        relative.to_string_lossy().hash(hasher);
        let Ok(metadata) = fs::symlink_metadata(&path) else {
            return false;
        };
        metadata.file_type().is_symlink().hash(hasher);
        metadata.is_dir().hash(hasher);
        metadata.len().hash(hasher);
        hash_permissions(&metadata, hasher);
        if metadata.file_type().is_symlink() {
            let Ok(target) = fs::read_link(&path) else {
                return false;
            };
            target.to_string_lossy().hash(hasher);
        } else if metadata.is_file() {
            let remaining = MAX_STATUS_CONTENT_BYTES.saturating_sub(*content_bytes);
            if metadata.len() > remaining as u64 {
                return false;
            }
            let Ok(mut file) = crate::fs_ops::open_regular_file_with_metadata(&path, &metadata)
            else {
                return false;
            };
            let mut buffer = [0u8; 8192];
            loop {
                let Ok(read) = file.read(&mut buffer) else {
                    return false;
                };
                if read == 0 {
                    break;
                }
                buffer[..read].hash(hasher);
                *content_bytes = (*content_bytes).saturating_add(read);
                if *content_bytes > MAX_STATUS_CONTENT_BYTES {
                    return false;
                }
            }
            let Ok(after) = fs::symlink_metadata(&path) else {
                return false;
            };
            if after.len() != metadata.len() {
                return false;
            }
        }

        if metadata.is_dir() && !walk_manifest(root, &path, hasher, entries, content_bytes) {
            return false;
        }
    }
    true
}

fn hash_permissions(metadata: &fs::Metadata, hasher: &mut DefaultHasher) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        metadata.permissions().mode().hash(hasher);
    }
    #[cfg(not(unix))]
    {
        metadata.permissions().readonly().hash(hasher);
    }
}

/// Build the compact metadata projection consumed by the runtime ledger.
pub fn changed_receipt() -> serde_json::Map<String, serde_json::Value> {
    changed_receipt_with_ownership(INVOCATION_CGROUP_OWNERSHIP)
}

/// Build a receipt with explicit process-boundary provenance.  Spatial scope
/// and process ownership are intentionally separate: the former says which
/// workspace changed, while the latter says how confidently the executor
/// attributed the change.
pub fn changed_receipt_with_ownership(
    ownership: &str,
) -> serde_json::Map<String, serde_json::Value> {
    serde_json::Map::from_iter([
        (OBSERVED_FIELD.to_string(), serde_json::Value::Bool(true)),
        (
            SCOPE_FIELD.to_string(),
            serde_json::Value::String(BOUND_WORKSPACE_SCOPE.to_string()),
        ),
        (
            OWNERSHIP_FIELD.to_string(),
            serde_json::Value::String(ownership.to_string()),
        ),
        (
            RECEIPT_FIELD.to_string(),
            serde_json::json!({
                "schema": "workspace_mutation_receipt.v1",
                "source": "post_execution_fingerprint",
                "scope": BOUND_WORKSPACE_SCOPE,
                "changed": true,
                "ownership": ownership,
            }),
        ),
    ])
}

/// Build a compact receipt for a successful, structured workspace writer.
///
/// The tool contract and the owner executor already performed path and
/// permission checks before returning success.  The receipt therefore binds
/// the *execution fact* to the owner route without copying host paths or
/// asking a remote server to stat the file.  Post-mutation observation is
/// still required by the runtime; this receipt only proves that a typed
/// workspace-writing boundary occurred.
pub fn typed_workspace_tool_receipt() -> serde_json::Map<String, serde_json::Value> {
    serde_json::Map::from_iter([
        (OBSERVED_FIELD.to_string(), serde_json::Value::Bool(true)),
        (
            SCOPE_FIELD.to_string(),
            serde_json::Value::String(BOUND_WORKSPACE_SCOPE.to_string()),
        ),
        (
            OWNERSHIP_FIELD.to_string(),
            serde_json::Value::String(TYPED_WORKSPACE_TOOL_OWNERSHIP.to_string()),
        ),
        (
            RECEIPT_FIELD.to_string(),
            serde_json::json!({
                "schema": "workspace_mutation_receipt.v1",
                "source": "typed_workspace_tool",
                "scope": BOUND_WORKSPACE_SCOPE,
                "changed": true,
                "ownership": TYPED_WORKSPACE_TOOL_OWNERSHIP,
            }),
        ),
    ])
}

/// Produce a structured-writer receipt only after the owner has established
/// both sides of the contract: this was an applied (not dry-run) operation,
/// and every explicit target resolves inside the bound workspace.  The
/// generic `may mutate` predicate is intentionally not used here; it is an
/// admission/lease decision, not evidence that bytes changed.
pub fn typed_workspace_tool_receipt_for_applied(
    name: &str,
    args: &serde_json::Value,
    workspace_root: &Path,
    is_error: bool,
    applied: bool,
) -> Option<serde_json::Map<String, serde_json::Value>> {
    typed_workspace_tool_applied_bound(name, args, workspace_root, is_error, applied)
        .then(typed_workspace_tool_receipt)
}

/// Validate a direct writer's applied fact against its original bound target.
/// The caller must obtain `applied` from the executor, never from tool prose.
pub fn typed_workspace_tool_applied_bound(
    name: &str,
    args: &serde_json::Value,
    workspace_root: &Path,
    is_error: bool,
    applied: bool,
) -> bool {
    // `rename_symbol` and the LSP contract are preview-first: omitted
    // `dry_run` means preview, not an applied mutation.  Do not infer a
    // changed receipt merely because the tool is in the mutation family.
    let dry_run = args
        .get("dry_run")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(matches!(name, "rename_symbol" | "lsp"));
    !(is_error
        || !applied
        || dry_run
        || !crate::executor::is_workspace_mutation_tool(name, args)
        || !structured_targets_are_bound(name, args, workspace_root))
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WorkspaceFileStateIdentity {
    pub kind: String,
    pub sha256: String,
    pub bytes: u64,
}

const MAX_CONVERGENCE_SNAPSHOT_BYTES: u64 = 10 * 1024 * 1024;
const MAX_PENDING_CONVERGENCE_SNAPSHOTS: usize = 4096;

#[derive(Debug, Clone, Default)]
pub struct DesiredStateConvergenceTracker {
    pending: Arc<std::sync::Mutex<PendingConvergenceSnapshots>>,
}

#[derive(Debug, Default)]
struct PendingConvergenceSnapshots {
    entries: HashMap<(String, String), u64>,
    next_sequence: u64,
}

impl DesiredStateConvergenceTracker {
    pub fn register(&self, authority: &str, receipt: &serde_json::Value) -> bool {
        if authority.trim().is_empty() {
            return false;
        }
        let Some(target) = typed_workspace_desired_state_convergence_target(receipt) else {
            return false;
        };
        let mut pending = recover_mutex(&self.pending);
        let key = (authority.to_string(), target.to_string());
        if !pending.entries.contains_key(&key)
            && pending.entries.len() >= MAX_PENDING_CONVERGENCE_SNAPSHOTS
            && let Some(oldest) = pending
                .entries
                .iter()
                .min_by_key(|(_, sequence)| **sequence)
                .map(|(key, _)| key.clone())
        {
            // Capacity eviction only revokes the old strong-snapshot lane; it
            // cannot create positive evidence. The abandoned runtime receipt
            // therefore remains pending/fails closed, while a long-lived
            // executor can continue serving a new live turn.
            pending.entries.remove(&oldest);
        }
        // One later full observation settles every identical no-op writer for
        // this live authority/target. Counting retries would make an
        // idempotent model retry require an arbitrary number of reads and
        // retain stale authority after the first strong snapshot.
        let sequence = pending.next_sequence;
        pending.next_sequence = pending.next_sequence.wrapping_add(1);
        pending.entries.insert(key, sequence);
        true
    }

    pub fn requires_snapshot_lease(
        &self,
        authority: &str,
        name: &str,
        args: &serde_json::Value,
        workspace_root: &Path,
    ) -> bool {
        let Some(target) = full_read_file_normalized_target(name, args, workspace_root) else {
            return false;
        };
        recover_mutex(&self.pending)
            .entries
            .contains_key(&(authority.to_string(), target))
    }

    pub fn consume_snapshot(
        &self,
        authority: &str,
        name: &str,
        args: &serde_json::Value,
        workspace_root: &Path,
    ) {
        let Some(target) = full_read_file_normalized_target(name, args, workspace_root) else {
            return;
        };
        let key = (authority.to_string(), target);
        recover_mutex(&self.pending).entries.remove(&key);
    }

    pub fn clear_authority(&self, authority: &str) {
        recover_mutex(&self.pending)
            .entries
            .retain(|(owner, _), _| owner != authority);
    }

    #[cfg(test)]
    fn pending_count(&self) -> usize {
        recover_mutex(&self.pending).entries.len()
    }
}

#[derive(Debug, Default)]
pub struct TypedWorkspaceConvergenceProjection {
    pub convergence_receipt: Option<serde_json::Map<String, serde_json::Value>>,
    pub observation_receipt: Option<serde_json::Map<String, serde_json::Value>>,
}

/// Project the live desired-state lane at the workspace-owner boundary.
///
/// All executors use this single transition so receipt publication cannot
/// drift from tracker registration or strong-observer consumption. Mutation
/// receipts remain a separate contract and are intentionally not handled
/// here.
#[allow(clippy::too_many_arguments)]
pub fn project_typed_workspace_convergence(
    tracker: &DesiredStateConvergenceTracker,
    authority: Option<&str>,
    name: &str,
    args: &serde_json::Value,
    workspace_root: &Path,
    is_error: bool,
    desired_state: Option<&WorkspaceFileStateIdentity>,
    convergence_allowed: bool,
    targeted_observer: bool,
    strong_snapshot_authority: bool,
) -> Result<TypedWorkspaceConvergenceProjection, &'static str> {
    let convergence_receipt = typed_workspace_desired_state_convergence_receipt_for(
        name,
        args,
        workspace_root,
        is_error,
        convergence_allowed.then_some(desired_state).flatten(),
    );
    if let Some(receipt) = convergence_receipt.as_ref() {
        let authority = authority
            .filter(|authority| !authority.trim().is_empty())
            .ok_or("desired-state convergence requires non-empty live run/turn authority")?;
        let registered = receipt
            .get(RECEIPT_FIELD)
            .is_some_and(|value| tracker.register(authority, value));
        if !registered {
            return Err("desired-state convergence tracker rejected owner receipt");
        }
    }

    let observation_receipt = if targeted_observer {
        let authority = authority
            .filter(|authority| !authority.trim().is_empty())
            .ok_or("desired-state observation requires non-empty live run/turn authority")?;
        let receipt = typed_workspace_observation_snapshot_receipt_for(
            name,
            args,
            workspace_root,
            is_error,
            strong_snapshot_authority,
        );
        if receipt.is_some() {
            tracker.consume_snapshot(authority, name, args, workspace_root);
        }
        receipt
    } else {
        typed_workspace_observation_receipt_for(name, args, workspace_root, is_error)
    };

    Ok(TypedWorkspaceConvergenceProjection {
        convergence_receipt,
        observation_receipt,
    })
}

pub fn workspace_file_state_identity(bytes: &[u8]) -> WorkspaceFileStateIdentity {
    WorkspaceFileStateIdentity {
        kind: "file_bytes".to_string(),
        sha256: hex::encode(Sha256::digest(bytes)),
        bytes: u64::try_from(bytes.len()).unwrap_or(u64::MAX),
    }
}

fn write_file_invocation_desired_state_identity(
    args: &serde_json::Value,
) -> Option<WorkspaceFileStateIdentity> {
    let raw_path = args.get("path")?.as_str()?;
    let content = args.get("content")?.as_str()?;
    let normalized = crate::fs_ops::normalize_content_before_write(Path::new(raw_path), content);
    Some(workspace_file_state_identity(normalized.as_bytes()))
}

fn validated_workspace_file_state_identity(
    value: &serde_json::Value,
) -> Option<WorkspaceFileStateIdentity> {
    let object = value.as_object()?;
    if object.len() != 3
        || object.get("kind").and_then(serde_json::Value::as_str) != Some("file_bytes")
    {
        return None;
    }
    let sha256 = object.get("sha256")?.as_str()?;
    if sha256.len() != 64
        || !sha256
            .as_bytes()
            .iter()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
    {
        return None;
    }
    Some(WorkspaceFileStateIdentity {
        kind: "file_bytes".to_string(),
        sha256: sha256.to_string(),
        bytes: object.get("bytes")?.as_u64()?,
    })
}

pub fn workspace_desired_state_convergence_marker(
    requested_state: &WorkspaceFileStateIdentity,
    desired_state: &WorkspaceFileStateIdentity,
) -> serde_json::Value {
    let marker_id = uuid::Uuid::new_v4().to_string();
    let mut registry = recover_mutex(DESIRED_STATE_MARKER_REGISTRY.get_or_init(Default::default));
    if registry.len() < MAX_LIVE_DESIRED_STATE_MARKERS {
        registry.insert(
            marker_id.clone(),
            (requested_state.clone(), desired_state.clone()),
        );
    }
    drop(registry);
    serde_json::json!({
        "schema": DESIRED_STATE_CONVERGENCE_MARKER_SCHEMA,
        "marker_id": marker_id,
        "state": "already_desired",
        "request": requested_state,
        "desired_state": desired_state,
    })
}

/// Consume the owner-internal convergence marker exactly once.  A bare bool,
/// malformed state binding, invocation mismatch, or simultaneous mutation
/// claim is an executor integrity error rather than completion authority.
pub fn consume_workspace_desired_state_convergence_marker(
    fields: &mut Option<serde_json::Map<String, serde_json::Value>>,
    args: &serde_json::Value,
    workspace_root: &Path,
) -> Result<Option<WorkspaceFileStateIdentity>, &'static str> {
    let Some(fields) = fields.as_mut() else {
        return Ok(None);
    };
    let Some(marker) = fields.remove(DESIRED_STATE_CONVERGED_FIELD) else {
        return Ok(None);
    };
    let registered = marker
        .get("marker_id")
        .and_then(serde_json::Value::as_str)
        .and_then(|marker_id| {
            recover_mutex(DESIRED_STATE_MARKER_REGISTRY.get_or_init(Default::default))
                .remove(marker_id)
        });
    if fields
        .get("workspace_mutation_applied")
        .and_then(serde_json::Value::as_bool)
        == Some(true)
        || fields.contains_key(RECEIPT_FIELD)
        || fields.contains_key(OBSERVATION_RECEIPT_FIELD)
    {
        return Err("desired-state convergence marker conflicts with existing workspace authority");
    }
    let object = marker
        .as_object()
        .ok_or("desired-state convergence marker must be an owner-produced structured value")?;
    if object.len() != 5
        || object.get("schema").and_then(serde_json::Value::as_str)
            != Some(DESIRED_STATE_CONVERGENCE_MARKER_SCHEMA)
        || object.get("state").and_then(serde_json::Value::as_str) != Some("already_desired")
    {
        return Err("desired-state convergence marker schema is invalid");
    }
    let registered = registered
        .ok_or("desired-state convergence marker is forged, expired, or already consumed")?;
    let request = validated_workspace_file_state_identity(
        object
            .get("request")
            .ok_or("desired-state convergence marker is missing its request binding")?,
    )
    .ok_or("desired-state convergence request binding is invalid")?;
    let requested_content = args
        .get("content")
        .and_then(serde_json::Value::as_str)
        .ok_or("desired-state convergence invocation has no string content")?;
    if request != workspace_file_state_identity(requested_content.as_bytes()) {
        return Err("desired-state convergence marker does not match the live invocation content");
    }
    let desired_state = validated_workspace_file_state_identity(
        object
            .get("desired_state")
            .ok_or("desired-state convergence marker is missing desired state")?,
    )
    .ok_or("desired-state convergence desired-state binding is invalid")?;
    if registered != (request, desired_state.clone())
        || crate::fs_ops::write_file_desired_state_identity(workspace_root, args)
            != Some(desired_state.clone())
    {
        return Err("desired-state convergence marker does not match the typed writer outcome");
    }
    Ok(Some(desired_state))
}

pub fn discard_workspace_desired_state_convergence_marker(
    fields: &mut serde_json::Map<String, serde_json::Value>,
) {
    let Some(marker) = fields.remove(DESIRED_STATE_CONVERGED_FIELD) else {
        return;
    };
    let Some(marker_id) = marker.get("marker_id").and_then(serde_json::Value::as_str) else {
        return;
    };
    recover_mutex(DESIRED_STATE_MARKER_REGISTRY.get_or_init(Default::default)).remove(marker_id);
}

/// Produce live, owner-bound evidence that a complete-state typed writer did
/// not mutate because its exact requested target state already existed.
///
/// This is deliberately not a mutation receipt: `changed` is false and the
/// runtime may use it only together with a later, same-target typed
/// observation from the same live invocation.  Patch-style writers are not
/// eligible because a no-op patch does not prove a complete desired state.
pub fn typed_workspace_desired_state_convergence_receipt_for(
    name: &str,
    args: &serde_json::Value,
    workspace_root: &Path,
    is_error: bool,
    desired_state: Option<&WorkspaceFileStateIdentity>,
) -> Option<serde_json::Map<String, serde_json::Value>> {
    if is_error
        || desired_state.is_none()
        || name != "write_file"
        || args
            .get("delete")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false)
    {
        return None;
    }
    let target = normalized_bound_target_identity(name, args, workspace_root)?;
    let invocation_target = raw_invocation_target_identity(name, args)?;
    let desired_state = desired_state?.clone();
    let request = workspace_file_state_identity(args.get("content")?.as_str()?.as_bytes());
    if write_file_invocation_desired_state_identity(args) != Some(desired_state.clone()) {
        return None;
    }
    let normalized_path = target.get("path")?.as_str()?;
    if stable_bounded_file_state_identity(&workspace_root.join(normalized_path))? != desired_state {
        return None;
    }
    Some(serde_json::Map::from_iter([
        (
            SCOPE_FIELD.to_string(),
            serde_json::Value::String(BOUND_WORKSPACE_SCOPE.to_string()),
        ),
        (
            RECEIPT_FIELD.to_string(),
            serde_json::json!({
                "schema": "workspace_desired_state_convergence_receipt.v1",
                "source": "typed_workspace_writer",
                "scope": BOUND_WORKSPACE_SCOPE,
                "ownership": TYPED_WORKSPACE_TOOL_OWNERSHIP,
                "authority": "live_invocation",
                "receipt_id": uuid::Uuid::new_v4().to_string(),
                "target": target,
                "invocation_target": invocation_target,
                "request": request,
                "desired_state": desired_state,
                "state": "already_desired",
                "changed": false,
            }),
        ),
    ]))
}

fn structured_targets_are_bound(
    name: &str,
    args: &serde_json::Value,
    workspace_root: &Path,
) -> bool {
    // Patch commands can contain paths in an opaque patch; guessing those
    // paths would turn scope into a lexical
    // claim. Their executor may add a richer receipt later.
    if name == "apply_patch" {
        return false;
    }

    let object = match args.as_object() {
        Some(object) => object,
        None => return false,
    };
    // Multi-file edit entries may each carry their own target. Every such
    // target must be bound; accepting only the top-level path would let a
    // mixed external batch inherit a false workspace scope.
    if matches!(name, "str_replace" | "multi_edit")
        && let Some(edits) = object.get("edits").and_then(serde_json::Value::as_array)
    {
        let top_path = object.get("path").and_then(serde_json::Value::as_str);
        if edits.is_empty() {
            return false;
        }
        for edit in edits {
            let Some(path) = edit
                .get("path")
                .and_then(serde_json::Value::as_str)
                .or(top_path)
            else {
                return false;
            };
            if crate::fs_ops::resolve_path_sandboxed(workspace_root, path, &[]).is_err() {
                return false;
            }
        }
        return true;
    }
    // `rename_symbol` searches the whole bound project when `path` is
    // omitted, so the omission itself is a bound target.  Other structured
    // writers must expose an explicit path for an owner receipt.
    if name == "rename_symbol" && !object.contains_key("path") {
        return true;
    }
    let keys: &[&str] = if name == "lsp" {
        &["file"]
    } else {
        &[
            "path",
            "file_path",
            "notebook_path",
            "target",
            "destination",
            "dest",
        ]
    };
    let mut found = false;
    for key in keys {
        let Some(value) = object.get(*key) else {
            continue;
        };
        found = true;
        let Some(path) = value.as_str() else {
            return false;
        };
        if crate::fs_ops::resolve_path_sandboxed(workspace_root, path, &[]).is_err() {
            return false;
        }
    }
    found
}

fn normalized_bound_target_identity(
    name: &str,
    args: &serde_json::Value,
    workspace_root: &Path,
) -> Option<serde_json::Value> {
    let object = args.as_object()?;
    let keys: &[&str] = if name == "lsp" {
        &["file"]
    } else {
        &[
            "path",
            "file_path",
            "notebook_path",
            "target",
            "destination",
            "dest",
            "root",
            "directory",
        ]
    };
    let mut normalized_target: Option<String> = None;
    for key in keys {
        let Some(raw) = object.get(*key) else {
            continue;
        };
        let raw = raw.as_str()?;
        let resolved = crate::fs_ops::resolve_path_sandboxed(workspace_root, raw, &[]).ok()?;
        let relative = crate::fs_ops::relative_to_workspace_root(workspace_root, &resolved)?;
        let normalized = normalized_relative_target(&relative)?;
        if normalized_target
            .as_ref()
            .is_some_and(|existing| existing != &normalized)
        {
            return None;
        }
        normalized_target = Some(normalized);
    }
    let normalized = normalized_target?;
    let digest = desired_state_target_digest(&normalized);
    Some(serde_json::json!({
        "kind": "workspace_relative_path",
        "path": normalized,
        "sha256": digest,
    }))
}

fn normalized_relative_target(relative: &Path) -> Option<String> {
    let mut parts = Vec::new();
    for component in relative.components() {
        match component {
            Component::Normal(part) => parts.push(part.to_str()?.to_string()),
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => return None,
        }
    }
    (!parts.is_empty()).then(|| parts.join("/"))
}

fn desired_state_target_digest(normalized: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"astra.workspace_target.v1\0");
    hasher.update(normalized.as_bytes());
    hex::encode(hasher.finalize())
}

fn raw_invocation_target_identity(
    name: &str,
    args: &serde_json::Value,
) -> Option<serde_json::Value> {
    let key = if name == "lsp" { "file" } else { "path" };
    let raw = args.get(key)?.as_str()?;
    let mut hasher = Sha256::new();
    hasher.update(b"astra.workspace_invocation_target.v1\0");
    hasher.update(raw.as_bytes());
    Some(serde_json::json!({
        "kind": "tool_path_argument",
        "sha256": hex::encode(hasher.finalize()),
    }))
}

fn validated_raw_invocation_target_identity(value: &serde_json::Value) -> bool {
    let Some(object) = value.as_object() else {
        return false;
    };
    object.len() == 2
        && object.get("kind").and_then(serde_json::Value::as_str) == Some("tool_path_argument")
        && object
            .get("sha256")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|digest| {
                digest.len() == 64
                    && digest
                        .as_bytes()
                        .iter()
                        .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
            })
}

fn validated_target_identity(value: &serde_json::Value) -> Option<&str> {
    let target = value.get("target")?.as_object()?;
    if target.get("kind").and_then(serde_json::Value::as_str) != Some("workspace_relative_path") {
        return None;
    }
    let path = target.get("path")?.as_str()?;
    let normalized = normalized_relative_target(Path::new(path))?;
    let expected_digest = desired_state_target_digest(path);
    if normalized != path
        || target.get("sha256").and_then(serde_json::Value::as_str)
            != Some(expected_digest.as_str())
    {
        return None;
    }
    Some(path)
}

/// Validate the owner-produced structured-writer receipt.  This is separate
/// from the shell receipt validator because the two routes have different
/// provenance contracts; neither accepts model text or an arbitrary metadata
/// shape as evidence.
pub fn is_typed_workspace_tool_receipt(value: &serde_json::Value) -> bool {
    value.get("schema").and_then(serde_json::Value::as_str) == Some("workspace_mutation_receipt.v1")
        && value.get("source").and_then(serde_json::Value::as_str) == Some("typed_workspace_tool")
        && value.get("scope").and_then(serde_json::Value::as_str) == Some(BOUND_WORKSPACE_SCOPE)
        && value.get("changed").and_then(serde_json::Value::as_bool) == Some(true)
        && value.get("ownership").and_then(serde_json::Value::as_str)
            == Some(TYPED_WORKSPACE_TOOL_OWNERSHIP)
}

pub fn is_typed_workspace_desired_state_convergence_receipt(value: &serde_json::Value) -> bool {
    value.get("schema").and_then(serde_json::Value::as_str)
        == Some("workspace_desired_state_convergence_receipt.v1")
        && value.get("source").and_then(serde_json::Value::as_str) == Some("typed_workspace_writer")
        && value.get("scope").and_then(serde_json::Value::as_str) == Some(BOUND_WORKSPACE_SCOPE)
        && value.get("ownership").and_then(serde_json::Value::as_str)
            == Some(TYPED_WORKSPACE_TOOL_OWNERSHIP)
        && value.get("authority").and_then(serde_json::Value::as_str) == Some("live_invocation")
        && value.get("state").and_then(serde_json::Value::as_str) == Some("already_desired")
        && value.get("changed").and_then(serde_json::Value::as_bool) == Some(false)
        && value
            .get("receipt_id")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|id| uuid::Uuid::parse_str(id).is_ok())
        && validated_target_identity(value).is_some()
        && value
            .get("invocation_target")
            .is_some_and(validated_raw_invocation_target_identity)
        && value
            .get("request")
            .and_then(validated_workspace_file_state_identity)
            .is_some()
        && value
            .get("desired_state")
            .and_then(validated_workspace_file_state_identity)
            .is_some()
}

pub fn typed_workspace_desired_state_convergence_target(value: &serde_json::Value) -> Option<&str> {
    is_typed_workspace_desired_state_convergence_receipt(value)
        .then(|| validated_target_identity(value))
        .flatten()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypedWorkspaceDesiredStateConvergenceEvidence {
    pub target: String,
    pub invocation_target: serde_json::Value,
    pub request: WorkspaceFileStateIdentity,
    pub desired_state: WorkspaceFileStateIdentity,
    pub receipt_id: String,
}

pub fn typed_workspace_desired_state_convergence_evidence(
    value: &serde_json::Value,
) -> Option<TypedWorkspaceDesiredStateConvergenceEvidence> {
    Some(TypedWorkspaceDesiredStateConvergenceEvidence {
        target: typed_workspace_desired_state_convergence_target(value)?.to_string(),
        invocation_target: value.get("invocation_target")?.clone(),
        request: validated_workspace_file_state_identity(value.get("request")?)?,
        desired_state: validated_workspace_file_state_identity(value.get("desired_state")?)?,
        receipt_id: value.get("receipt_id")?.as_str()?.to_string(),
    })
}

pub fn typed_workspace_desired_state_convergence_evidence_for_invocation(
    value: &serde_json::Value,
    args: &serde_json::Value,
) -> Option<TypedWorkspaceDesiredStateConvergenceEvidence> {
    let evidence = typed_workspace_desired_state_convergence_evidence(value)?;
    if raw_invocation_target_identity("write_file", args)
        != Some(evidence.invocation_target.clone())
        || args
            .get("content")
            .and_then(serde_json::Value::as_str)
            .map(|content| workspace_file_state_identity(content.as_bytes()))
            != Some(evidence.request.clone())
        || write_file_invocation_desired_state_identity(args)
            != Some(evidence.desired_state.clone())
    {
        return None;
    }
    Some(evidence)
}

/// Structured tools whose successful result is an observation of the bound
/// workspace.  The list is a tool-contract boundary, not a command/file-name
/// heuristic; opaque shell and MCP results never enter this lane.
pub fn is_typed_workspace_observer(name: &str) -> bool {
    matches!(
        name,
        "read_file"
            | "read_metadata"
            | "list_dir"
            | "glob"
            | "grep"
            | "find_definition"
            | "find_references"
            | "lsp"
            | "inspect_file"
    )
}

pub fn typed_workspace_observation_receipt() -> serde_json::Map<String, serde_json::Value> {
    serde_json::Map::from_iter([
        (
            OBSERVATION_SCOPE_FIELD.to_string(),
            serde_json::Value::String(BOUND_WORKSPACE_SCOPE.to_string()),
        ),
        (
            OBSERVATION_RECEIPT_FIELD.to_string(),
            serde_json::json!({
                "schema": "workspace_observation_receipt.v1",
                "source": "typed_workspace_observer",
                "scope": BOUND_WORKSPACE_SCOPE,
                "ownership": TYPED_WORKSPACE_OBSERVER_OWNERSHIP,
            }),
        ),
    ])
}

/// The observer receipt is portable only when the owner can bind its explicit
/// path arguments. Tools with no path default to the already-bound workspace;
/// an explicit external path is never upgraded by tool name alone.
pub fn typed_workspace_observation_receipt_for(
    name: &str,
    args: &serde_json::Value,
    workspace_root: &Path,
    is_error: bool,
) -> Option<serde_json::Map<String, serde_json::Value>> {
    if is_error
        || !is_typed_workspace_observer(name)
        || (name == "lsp"
            && args.get("dry_run").and_then(serde_json::Value::as_bool) == Some(false))
    {
        return None;
    }
    let object = args.as_object()?;
    let keys: &[&str] = if name == "glob" {
        // `pattern` is a selector, not a filesystem operand.  Treating it as
        // a path would reject ordinary bound glob observations and would
        // couple evidence to the spelling of a pattern.
        &["path"]
    } else if name == "lsp" {
        // LSP's workspace is not a safe inference from the tool name: its
        // file operand is the actual scope-bearing contract.
        &["file"]
    } else {
        &[
            "path",
            "file_path",
            "notebook_path",
            "target",
            "destination",
            "dest",
            "root",
            "directory",
        ]
    };
    if name == "lsp" && !object.contains_key("file") {
        return None;
    }
    for key in keys {
        let Some(value) = object.get(*key) else {
            continue;
        };
        let path = value.as_str()?;
        if crate::fs_ops::resolve_path_sandboxed(workspace_root, path, &[]).is_err() {
            return None;
        }
    }
    let mut receipt = typed_workspace_observation_receipt();
    if let Some(target) = normalized_bound_target_identity(name, args, workspace_root)
        && let Some(value) = receipt.get_mut(OBSERVATION_RECEIPT_FIELD)
        && let Some(object) = value.as_object_mut()
    {
        object.insert("target".to_string(), target);
        object.insert(
            "invocation_target".to_string(),
            raw_invocation_target_identity(name, args)?,
        );
    }
    Some(receipt)
}

/// Produce a fresh owner snapshot for a targeted typed observer. Callers must
/// hold the bound-workspace observation lease across tool execution and this
/// receipt mint so the state digest cannot be borrowed from a concurrent
/// writer. Generic observer receipts remain valid for ordinary settlement but
/// cannot pair with desired-state convergence.
pub fn typed_workspace_observation_snapshot_receipt_for(
    name: &str,
    args: &serde_json::Value,
    workspace_root: &Path,
    is_error: bool,
    snapshot_authority: bool,
) -> Option<serde_json::Map<String, serde_json::Value>> {
    if !snapshot_authority {
        return None;
    }
    let mut receipt =
        typed_workspace_observation_receipt_for(name, args, workspace_root, is_error)?;
    let value = receipt
        .get_mut(OBSERVATION_RECEIPT_FIELD)?
        .as_object_mut()?;
    let normalized_path =
        validated_target_identity(&serde_json::Value::Object(value.clone()))?.to_string();
    let observed_state =
        stable_bounded_file_state_identity(&workspace_root.join(&normalized_path))?;
    value.insert(
        "observed_state".to_string(),
        serde_json::to_value(observed_state).ok()?,
    );
    value.insert(
        "observation_id".to_string(),
        serde_json::Value::String(uuid::Uuid::new_v4().to_string()),
    );
    Some(receipt)
}

fn stable_bounded_file_state_identity(path: &Path) -> Option<WorkspaceFileStateIdentity> {
    fn capture(path: &Path) -> Option<WorkspaceFileStateIdentity> {
        let mut file = crate::fs_ops::open_regular_file(path).ok()?;
        let metadata = file.metadata().ok()?;
        if metadata.len() > MAX_CONVERGENCE_SNAPSHOT_BYTES {
            return None;
        }
        let mut hasher = Sha256::new();
        let mut total = 0_u64;
        let mut buffer = [0_u8; 64 * 1024];
        loop {
            let read = file.read(&mut buffer).ok()?;
            if read == 0 {
                break;
            }
            total = total.checked_add(u64::try_from(read).ok()?)?;
            if total > MAX_CONVERGENCE_SNAPSHOT_BYTES {
                return None;
            }
            hasher.update(&buffer[..read]);
        }
        (total == metadata.len()).then(|| WorkspaceFileStateIdentity {
            kind: "file_bytes".to_string(),
            sha256: hex::encode(hasher.finalize()),
            bytes: total,
        })
    }

    let first = capture(path)?;
    let second = capture(path)?;
    (first == second).then_some(second)
}

pub fn is_typed_workspace_observation_receipt(value: &serde_json::Value) -> bool {
    value.get("schema").and_then(serde_json::Value::as_str)
        == Some("workspace_observation_receipt.v1")
        && value.get("source").and_then(serde_json::Value::as_str)
            == Some("typed_workspace_observer")
        && value.get("scope").and_then(serde_json::Value::as_str) == Some(BOUND_WORKSPACE_SCOPE)
        && value.get("ownership").and_then(serde_json::Value::as_str)
            == Some(TYPED_WORKSPACE_OBSERVER_OWNERSHIP)
}

pub fn typed_workspace_observation_target(value: &serde_json::Value) -> Option<&str> {
    is_typed_workspace_observation_receipt(value)
        .then(|| validated_target_identity(value))
        .flatten()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypedWorkspaceObservationEvidence {
    pub target: String,
    pub invocation_target: serde_json::Value,
    pub observed_state: WorkspaceFileStateIdentity,
    pub observation_id: String,
}

pub fn typed_workspace_observation_evidence(
    value: &serde_json::Value,
) -> Option<TypedWorkspaceObservationEvidence> {
    if !is_typed_workspace_observation_receipt(value) {
        return None;
    }
    if !value
        .get("invocation_target")
        .is_some_and(validated_raw_invocation_target_identity)
    {
        return None;
    }
    let observation_id = value.get("observation_id")?.as_str()?;
    uuid::Uuid::parse_str(observation_id).ok()?;
    Some(TypedWorkspaceObservationEvidence {
        target: validated_target_identity(value)?.to_string(),
        invocation_target: value.get("invocation_target")?.clone(),
        observed_state: validated_workspace_file_state_identity(value.get("observed_state")?)?,
        observation_id: observation_id.to_string(),
    })
}

pub fn typed_workspace_observation_evidence_for_invocation(
    value: &serde_json::Value,
    name: &str,
    args: &serde_json::Value,
) -> Option<TypedWorkspaceObservationEvidence> {
    let evidence = typed_workspace_observation_evidence(value)?;
    (raw_invocation_target_identity(name, args) == Some(evidence.invocation_target.clone()))
        .then_some(evidence)
}

/// Return the canonical bound-workspace target for a complete `read_file`
/// observation.  The convergence tracker and runtime completion admission
/// share this exact normalization so the model-facing recovery boundary
/// cannot accept a path shape that the owner-side lease would reject later.
pub fn full_read_file_normalized_target(
    name: &str,
    args: &serde_json::Value,
    workspace_root: &Path,
) -> Option<String> {
    if name != "read_file"
        || args.get("start_line").is_some()
        || args.get("end_line").is_some()
        || args.get("outline").and_then(serde_json::Value::as_bool) == Some(true)
    {
        return None;
    }
    normalized_bound_target_identity(name, args, workspace_root)
        .and_then(|target| target.get("path")?.as_str().map(ToString::to_string))
}

/// Validate the owner-authored fact that a typed multi-path writer committed
/// a strict prefix before failing.  This is deliberately a separate schema
/// from a successful mutation receipt: it can quarantine attribution, but it
/// must never satisfy completion or budget authority.
pub fn is_typed_partial_workspace_mutation_receipt(value: &serde_json::Value) -> bool {
    value.get("schema").and_then(serde_json::Value::as_str)
        == Some("workspace_mutation_partial_receipt.v1")
        && value.get("source").and_then(serde_json::Value::as_str)
            == Some("typed_multi_path_writer")
        && value.get("scope").and_then(serde_json::Value::as_str) == Some(BOUND_WORKSPACE_SCOPE)
        && value.get("ownership").and_then(serde_json::Value::as_str)
            == Some(TYPED_MULTI_PATH_WRITER_OWNERSHIP)
        && value.get("changed").and_then(serde_json::Value::as_bool) == Some(true)
        && value
            .get("paths")
            .and_then(serde_json::Value::as_array)
            .is_some_and(|paths| {
                !paths.is_empty()
                    && paths
                        .iter()
                        .all(|path| path.as_str().is_some_and(|path| !path.trim().is_empty()))
            })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    const CROSS_PROCESS_LEASE_HELPER_ENV: &str =
        "ASTRA_TEST_CROSS_PROCESS_WORKSPACE_OBSERVATION_ROOT";
    const CROSS_PROCESS_LEASE_MARKER_ENV: &str =
        "ASTRA_TEST_CROSS_PROCESS_WORKSPACE_OBSERVATION_MARKER";
    const CROSS_PROCESS_LEASE_MODE_ENV: &str =
        "ASTRA_TEST_CROSS_PROCESS_WORKSPACE_OBSERVATION_MODE";

    /// Re-exec fixture for proving that the workspace observation lease is a
    /// process boundary, not merely a mutex inside one Astra process.
    #[cfg(unix)]
    #[test]
    fn captured_attribution_quarantines_original_state_after_two_root_retarget() {
        let container = tempfile::tempdir().unwrap();
        let a = container.path().join("a");
        let b = container.path().join("b");
        std::fs::create_dir(&a).unwrap();
        std::fs::create_dir(&b).unwrap();
        let original = WorkspaceAttributionState::capture(&a).unwrap();
        let other = WorkspaceAttributionState::capture(&b).unwrap();
        std::fs::rename(&a, container.path().join("moved-a")).unwrap();
        std::os::unix::fs::symlink(&b, &a).unwrap();
        original.quarantine();
        assert!(
            original
                .state
                .quarantined
                .load(std::sync::atomic::Ordering::Acquire)
        );
        assert!(
            !other
                .state
                .quarantined
                .load(std::sync::atomic::Ordering::Acquire)
        );
        assert!(
            !original
                .state
                .ownership_unsettled
                .load(std::sync::atomic::Ordering::Acquire)
        );
    }

    #[tokio::test]
    async fn cross_process_workspace_observation_lease_helper() {
        let Some(root) = std::env::var_os(CROSS_PROCESS_LEASE_HELPER_ENV) else {
            return;
        };
        let marker =
            std::env::var_os(CROSS_PROCESS_LEASE_MARKER_ENV).expect("cross-process helper marker");
        let mode = std::env::var(CROSS_PROCESS_LEASE_MODE_ENV)
            .unwrap_or_else(|_| "observation".to_string());
        match mode.as_str() {
            "observation" => {
                let _lease = acquire_workspace_observation_lease_with_options(
                    Path::new(&root),
                    None,
                    Duration::from_secs(5),
                )
                .await
                .expect("child acquires observation lease");
                fs::write(marker, "owned by observation").expect("child write");
            }
            "mutation" => {
                let _lease = acquire_workspace_mutation_lease_with_options(
                    Path::new(&root),
                    None,
                    Duration::from_secs(5),
                )
                .await
                .expect("child acquires mutation lease");
                fs::write(marker, "owned by mutation").expect("child write");
            }
            "recursive-writer" => {
                let _writer = begin_workspace_writer_with_options(
                    Path::new(&root),
                    None,
                    Duration::from_secs(120),
                )
                .await
                .expect("child acquires recursive writer barrier");
                fs::write(marker, "owned by recursive writer").expect("child write");
            }
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            "kernel-namespace-holder" => {
                let (specifications, _) = workspace_coordination_lock_specs(
                    Path::new(&root),
                    CoordinationLockKind::Observation,
                )
                .expect("coordination specifications");
                let _locks = specifications
                    .iter()
                    .map(|specification| {
                        try_acquire_kernel_coordination_namespace(
                            &specification.kernel_namespace_key,
                        )
                        .expect("kernel namespace bind")
                        .expect("uncontended kernel namespace")
                    })
                    .collect::<Vec<_>>();
                fs::write(marker, "kernel namespace held").expect("child marker");
                std::thread::sleep(Duration::from_secs(30));
            }
            #[cfg(target_os = "macos")]
            "macos-parent-flock-holder" => {
                use std::os::unix::fs::OpenOptionsExt;

                let gate = fs::OpenOptions::new()
                    .read(true)
                    .custom_flags(libc::O_CLOEXEC | libc::O_DIRECTORY)
                    .open("/private")
                    .expect("open parent directory flock target");
                fs2::FileExt::try_lock_exclusive(&gate)
                    .expect("hold external parent directory flock");
                fs::write(marker, "parent flock held").expect("child marker");
                std::thread::sleep(Duration::from_secs(30));
            }
            #[cfg(target_os = "macos")]
            "macos-raw-record-lock-holder" => {
                use std::os::fd::AsRawFd;
                use std::os::unix::fs::OpenOptionsExt;

                let (specifications, _) = workspace_coordination_lock_specs(
                    Path::new(&root),
                    CoordinationLockKind::Observation,
                )
                .expect("coordination specifications");
                let coordination_root =
                    stable_coordination_root().expect("trusted coordination root");
                let file = fs::OpenOptions::new()
                    .read(true)
                    .custom_flags(libc::O_CLOEXEC | libc::O_DIRECTORY)
                    .open(coordination_root)
                    .expect("open coordination root");
                for specification in specifications {
                    let mut lock = macos_coordination_record_lock(
                        macos_coordination_offset(&specification.kernel_namespace_key),
                        libc::F_RDLCK as libc::c_short,
                    );
                    assert_eq!(
                        unsafe { libc::fcntl(file.as_raw_fd(), libc::F_OFD_SETLK, &raw mut lock,) },
                        0,
                        "raw external record lock"
                    );
                }
                fs::write(marker, "raw record locks held").expect("child marker");
                std::thread::sleep(Duration::from_secs(30));
            }
            #[cfg(target_os = "macos")]
            "macos-simultaneous-contender" => {
                let marker = PathBuf::from(marker);
                let control = marker.parent().expect("contender control directory");
                let start = control.join("start");
                let active = control.join("active");
                let overlap = control.join("overlap");
                fs::write(&marker, "ready").expect("contender ready marker");
                let deadline = Instant::now() + Duration::from_secs(5);
                while !start.exists() && Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(1));
                }
                assert!(start.exists(), "contender start signal timed out");

                let lease = acquire_workspace_observation_lease_with_options(
                    Path::new(&root),
                    None,
                    Duration::from_secs(5),
                )
                .await
                .expect("simultaneous contender eventually acquires lease");
                let owns_sentinel = fs::OpenOptions::new()
                    .create_new(true)
                    .write(true)
                    .open(&active)
                    .is_ok();
                if !owns_sentinel {
                    fs::write(&overlap, "overlap observed").expect("overlap marker");
                }
                assert!(owns_sentinel, "two workspace generations overlapped");
                std::thread::sleep(Duration::from_millis(100));
                fs::remove_file(active).expect("release active-generation sentinel");
                drop(lease);
            }
            other => panic!("unknown helper mode: {other}"),
        }
    }

    fn typed_workspace_tool_receipt_for(
        name: &str,
        args: &serde_json::Value,
        workspace_root: &Path,
        is_error: bool,
    ) -> Option<serde_json::Map<String, serde_json::Value>> {
        typed_workspace_tool_receipt_for_applied(name, args, workspace_root, is_error, true)
    }

    fn manifest_snapshot(root: &Path) -> WorkspaceFingerprint {
        WorkspaceFingerprint::capture(root).expect("small workspace manifest")
    }

    #[test]
    fn manifest_fingerprint_detects_generic_interpreter_write() {
        let temp = tempfile::tempdir().expect("tempdir");
        fs::write(temp.path().join("input.txt"), "before").unwrap();
        let before = manifest_snapshot(temp.path());
        fs::write(temp.path().join("output.txt"), "created by python").unwrap();
        let after = manifest_snapshot(temp.path());
        assert!(before.changed_from(Some(after)));
    }

    #[test]
    fn overlarge_manifest_is_unknown_not_positive() {
        let temp = tempfile::tempdir().expect("tempdir");
        for index in 0..=MAX_MANIFEST_ENTRIES {
            fs::write(temp.path().join(format!("file-{index}")), "x").unwrap();
        }
        assert!(manifest_fingerprint(temp.path()).is_none());
    }

    #[test]
    fn changed_receipt_is_scoped_and_typed() {
        let receipt = changed_receipt();
        assert_eq!(receipt[OBSERVED_FIELD], serde_json::Value::Bool(true));
        assert_eq!(receipt[SCOPE_FIELD], BOUND_WORKSPACE_SCOPE);
        assert_eq!(receipt[OWNERSHIP_FIELD], INVOCATION_CGROUP_OWNERSHIP);
        assert_eq!(
            receipt[RECEIPT_FIELD]["schema"],
            "workspace_mutation_receipt.v1"
        );
        assert!(is_changed_receipt(&receipt[RECEIPT_FIELD]));
        assert!(is_authoritative_changed_receipt(&receipt[RECEIPT_FIELD]));
        let fallback = changed_receipt_with_ownership(FOREGROUND_PROCESS_GROUP_OWNERSHIP);
        assert!(is_changed_receipt(&fallback[RECEIPT_FIELD]));
        assert!(!is_authoritative_changed_receipt(&fallback[RECEIPT_FIELD]));
        let supervisor = changed_receipt_with_ownership(INVOCATION_SUPERVISOR_OWNERSHIP);
        assert!(is_changed_receipt(&supervisor[RECEIPT_FIELD]));
        assert!(is_authoritative_changed_receipt(&supervisor[RECEIPT_FIELD]));
        assert!(!is_changed_receipt(&serde_json::json!({
            "schema": "workspace_mutation_receipt.v1",
            "source": "post_execution_fingerprint",
            "scope": BOUND_WORKSPACE_SCOPE,
            "changed": true,
            "ownership": "model"
        })));
        assert!(!is_changed_receipt(&serde_json::json!({
            "schema": "workspace_mutation_receipt.v1",
            "source": "post_execution_fingerprint",
            "scope": BOUND_WORKSPACE_SCOPE,
            "changed": true,
        })));
        assert!(!is_changed_receipt(&serde_json::json!({
            "schema": "workspace_mutation_receipt.v1",
            "source": "model",
            "scope": BOUND_WORKSPACE_SCOPE,
            "changed": true,
        })));
        let typed = typed_workspace_tool_receipt();
        assert!(is_typed_workspace_tool_receipt(&typed[RECEIPT_FIELD]));
        assert!(!is_authoritative_changed_receipt(&typed[RECEIPT_FIELD]));
        assert!(!is_typed_workspace_tool_receipt(&serde_json::json!({
            "schema": "workspace_mutation_receipt.v1",
            "source": "model",
            "scope": BOUND_WORKSPACE_SCOPE,
            "changed": true,
            "ownership": TYPED_WORKSPACE_TOOL_OWNERSHIP,
        })));
        let observation = typed_workspace_observation_receipt();
        assert!(is_typed_workspace_observation_receipt(
            &observation[OBSERVATION_RECEIPT_FIELD]
        ));
        assert!(is_typed_workspace_observer("read_file"));
        assert!(!is_typed_workspace_observer("bash"));
    }

    #[test]
    fn applied_bound_fact_requires_a_successful_direct_writer_and_all_bound_targets() {
        let workspace = tempfile::tempdir().unwrap();
        let valid =
            serde_json::json!({"path": "target.txt", "old_str": "before", "new_str": "after"});
        assert!(typed_workspace_tool_applied_bound(
            "str_replace",
            &valid,
            workspace.path(),
            false,
            true
        ));
        assert!(!typed_workspace_tool_applied_bound(
            "str_replace",
            &valid,
            workspace.path(),
            false,
            false
        ));
        assert!(!typed_workspace_tool_applied_bound(
            "str_replace",
            &valid,
            workspace.path(),
            true,
            true
        ));
        assert!(!typed_workspace_tool_applied_bound(
            "bash",
            &valid,
            workspace.path(),
            false,
            true
        ));
        assert!(!typed_workspace_tool_applied_bound(
            "str_replace",
            &serde_json::json!({"path": "../outside.txt", "old_str": "before", "new_str": "after"}),
            workspace.path(),
            false,
            true
        ));
        assert!(!typed_workspace_tool_applied_bound(
            "multi_edit",
            &serde_json::json!({"edits": [{"path": "target.txt"}, {"path": "../outside.txt"}]}),
            workspace.path(),
            false,
            true
        ));
    }

    #[test]
    fn desired_state_convergence_is_distinct_target_bound_live_evidence() {
        let workspace = tempfile::tempdir().expect("workspace");
        let target = workspace.path().join("answer.txt");
        fs::write(&target, "done\n").expect("target");
        let args = serde_json::json!({"path": "./answer.txt", "content": "done\n"});
        let desired_state = workspace_file_state_identity(b"done\n");

        let fields = typed_workspace_desired_state_convergence_receipt_for(
            "write_file",
            &args,
            workspace.path(),
            false,
            Some(&desired_state),
        )
        .expect("owner-bound convergence receipt");
        let receipt = &fields[RECEIPT_FIELD];
        assert!(is_typed_workspace_desired_state_convergence_receipt(
            receipt
        ));
        assert!(!is_typed_workspace_tool_receipt(receipt));
        assert!(!is_changed_receipt(receipt));
        assert_eq!(receipt["changed"], false);
        assert_eq!(receipt["state"], "already_desired");
        assert_eq!(
            typed_workspace_desired_state_convergence_target(receipt),
            Some("answer.txt")
        );

        let observation = typed_workspace_observation_snapshot_receipt_for(
            "read_file",
            &serde_json::json!({"path": target}),
            workspace.path(),
            false,
            true,
        )
        .expect("same-target observation");
        assert_eq!(
            typed_workspace_observation_target(&observation[OBSERVATION_RECEIPT_FIELD]),
            Some("answer.txt")
        );

        let mut malformed = receipt.clone();
        malformed["target"]["sha256"] = serde_json::json!("forged");
        assert!(!is_typed_workspace_desired_state_convergence_receipt(
            &malformed
        ));
    }

    #[test]
    fn desired_state_convergence_rejects_non_owner_non_full_state_and_external_targets() {
        let workspace = tempfile::tempdir().expect("workspace");
        let outside = tempfile::NamedTempFile::new().expect("outside");
        let desired_state = workspace_file_state_identity(b"done");
        for (name, args, is_error, already_desired) in [
            (
                "str_replace",
                serde_json::json!({"path": "answer.txt", "old_str": "a", "new_str": "a"}),
                false,
                true,
            ),
            (
                "write_file",
                serde_json::json!({"path": outside.path(), "content": "done"}),
                false,
                true,
            ),
            (
                "write_file",
                serde_json::json!({"path": "answer.txt", "content": "done"}),
                true,
                true,
            ),
            (
                "write_file",
                serde_json::json!({"path": "answer.txt", "content": "done"}),
                false,
                false,
            ),
        ] {
            assert!(
                typed_workspace_desired_state_convergence_receipt_for(
                    name,
                    &args,
                    workspace.path(),
                    is_error,
                    already_desired.then_some(&desired_state),
                )
                .is_none()
            );
        }
    }

    #[test]
    fn desired_state_marker_is_owner_minted_single_use_and_conflict_closed() {
        let workspace = tempfile::tempdir().expect("workspace");
        fs::write(workspace.path().join("answer.txt"), "done\n").expect("target");
        let args = serde_json::json!({"path": "answer.txt", "content": "done"});
        let requested = workspace_file_state_identity(b"done");
        let desired = workspace_file_state_identity(b"done\n");
        let marker = workspace_desired_state_convergence_marker(&requested, &desired);
        let mut fields = Some(serde_json::Map::from_iter([(
            DESIRED_STATE_CONVERGED_FIELD.to_string(),
            marker.clone(),
        )]));

        assert_eq!(
            consume_workspace_desired_state_convergence_marker(
                &mut fields,
                &args,
                workspace.path(),
            )
            .expect("owner marker"),
            Some(desired.clone())
        );
        assert!(
            !fields
                .as_ref()
                .expect("fields")
                .contains_key(DESIRED_STATE_CONVERGED_FIELD)
        );

        let mut reused = Some(serde_json::Map::from_iter([(
            DESIRED_STATE_CONVERGED_FIELD.to_string(),
            marker,
        )]));
        assert!(
            consume_workspace_desired_state_convergence_marker(
                &mut reused,
                &args,
                workspace.path(),
            )
            .is_err()
        );

        let mut forged = Some(serde_json::Map::from_iter([(
            DESIRED_STATE_CONVERGED_FIELD.to_string(),
            serde_json::json!({
                "schema": DESIRED_STATE_CONVERGENCE_MARKER_SCHEMA,
                "marker_id": uuid::Uuid::new_v4().to_string(),
                "state": "already_desired",
                "request": requested,
                "desired_state": desired,
            }),
        )]));
        assert!(
            consume_workspace_desired_state_convergence_marker(
                &mut forged,
                &args,
                workspace.path(),
            )
            .is_err()
        );

        let conflict_marker = workspace_desired_state_convergence_marker(
            &workspace_file_state_identity(b"done"),
            &workspace_file_state_identity(b"done\n"),
        );
        let mut conflict = Some(serde_json::Map::from_iter([
            (DESIRED_STATE_CONVERGED_FIELD.to_string(), conflict_marker),
            (
                "workspace_mutation_applied".to_string(),
                serde_json::Value::Bool(true),
            ),
        ]));
        assert!(
            consume_workspace_desired_state_convergence_marker(
                &mut conflict,
                &args,
                workspace.path(),
            )
            .is_err()
        );
    }

    #[test]
    fn convergence_snapshot_tracker_is_authority_isolated_unexpired_and_bounded() {
        let workspace = tempfile::tempdir().expect("workspace");
        fs::write(workspace.path().join("answer.txt"), "done\n").expect("target");
        let write_args = serde_json::json!({"path": "answer.txt", "content": "done\n"});
        let desired = workspace_file_state_identity(b"done\n");
        let receipt = typed_workspace_desired_state_convergence_receipt_for(
            "write_file",
            &write_args,
            workspace.path(),
            false,
            Some(&desired),
        )
        .expect("receipt");
        let receipt = &receipt[RECEIPT_FIELD];
        let read_args = serde_json::json!({"path": "answer.txt"});
        let tracker = DesiredStateConvergenceTracker::default();
        assert!(tracker.register("session-a/turn-1", receipt));
        assert!(tracker.register("session-a/turn-1", receipt));
        assert_eq!(
            tracker.pending_count(),
            1,
            "idempotent writer retries must not accumulate read obligations"
        );
        assert!(tracker.requires_snapshot_lease(
            "session-a/turn-1",
            "read_file",
            &read_args,
            workspace.path(),
        ));
        assert!(!tracker.requires_snapshot_lease(
            "session-b/turn-1",
            "read_file",
            &read_args,
            workspace.path(),
        ));
        let other_executor_tracker = DesiredStateConvergenceTracker::default();
        assert!(!other_executor_tracker.requires_snapshot_lease(
            "session-a/turn-1",
            "read_file",
            &read_args,
            workspace.path(),
        ));
        let workspace_path = workspace.path().to_path_buf();
        std::thread::scope(|scope| {
            for index in 0..200 {
                let tracker = tracker.clone();
                let read_args = read_args.clone();
                let workspace_path = workspace_path.clone();
                scope.spawn(move || {
                    assert!(!tracker.requires_snapshot_lease(
                        &format!("other-session-{index}"),
                        "read_file",
                        &read_args,
                        &workspace_path,
                    ));
                });
            }
        });
        assert!(
            tracker.requires_snapshot_lease(
                "session-a/turn-1",
                "read_file",
                &read_args,
                workspace.path(),
            ),
            "authority is lifecycle-bound, not expired by elapsed/provider delay"
        );
        tracker.clear_authority("session-a/turn-1");
        assert!(!tracker.requires_snapshot_lease(
            "session-a/turn-1",
            "read_file",
            &read_args,
            workspace.path(),
        ));

        for index in 0..MAX_PENDING_CONVERGENCE_SNAPSHOTS {
            assert!(tracker.register(&format!("capacity-run-{index}"), receipt));
        }
        assert_eq!(tracker.pending_count(), MAX_PENDING_CONVERGENCE_SNAPSHOTS);
        assert!(tracker.register("overflow-run", receipt));
        assert_eq!(tracker.pending_count(), MAX_PENDING_CONVERGENCE_SNAPSHOTS);
        assert!(
            !tracker.requires_snapshot_lease(
                "capacity-run-0",
                "read_file",
                &read_args,
                workspace.path(),
            ),
            "bounded eviction must revoke the oldest abandoned authority rather than leak"
        );
        assert!(
            tracker.requires_snapshot_lease(
                "overflow-run",
                "read_file",
                &read_args,
                workspace.path(),
            ),
            "capacity must remain recoverable for a new live turn"
        );

        let large = workspace.path().join("large.txt");
        let file = fs::File::create(&large).expect("large file");
        file.set_len(MAX_CONVERGENCE_SNAPSHOT_BYTES + 1)
            .expect("sparse large file");
        assert!(
            typed_workspace_observation_snapshot_receipt_for(
                "read_file",
                &serde_json::json!({"path": "large.txt"}),
                workspace.path(),
                false,
                true,
            )
            .is_none()
        );
    }

    #[test]
    fn structured_receipts_respect_preview_defaults_and_lsp_scope() {
        let workspace = tempfile::tempdir().expect("workspace");
        let inside = workspace.path().join("src.rs");
        std::fs::write(&inside, "fn main() {}\n").expect("source");

        assert!(
            typed_workspace_tool_receipt_for(
                "rename_symbol",
                &serde_json::json!({"symbol": "old", "new_name": "new"}),
                workspace.path(),
                false
            )
            .is_none()
        );
        assert!(
            typed_workspace_tool_receipt_for(
                "rename_symbol",
                &serde_json::json!({"symbol": "old", "new_name": "new", "dry_run": false}),
                workspace.path(),
                false
            )
            .is_some()
        );

        assert!(
            typed_workspace_observation_receipt_for(
                "lsp",
                &serde_json::json!({"operation": "hover", "file": inside}),
                workspace.path(),
                false
            )
            .is_some()
        );
        assert!(
            typed_workspace_observation_receipt_for(
                "lsp",
                &serde_json::json!({"operation": "hover", "file": "/tmp/outside.rs"}),
                workspace.path(),
                false
            )
            .is_none()
        );
        assert!(
            typed_workspace_observation_receipt_for(
                "lsp",
                &serde_json::json!({"operation": "rename", "file": inside, "dry_run": false}),
                workspace.path(),
                false
            )
            .is_none()
        );
        assert!(
            typed_workspace_tool_receipt_for(
                "lsp",
                &serde_json::json!({"operation": "rename", "file": inside, "dry_run": false}),
                workspace.path(),
                false
            )
            .is_some()
        );
    }

    #[test]
    fn typed_structured_receipts_require_applied_bound_targets() {
        let workspace = tempfile::tempdir().expect("workspace");
        let inside = workspace.path().join("out.txt");
        let outside = tempfile::NamedTempFile::new().expect("outside");
        let inside_args = serde_json::json!({"path": inside});
        let outside_args = serde_json::json!({"path": outside.path()});

        assert!(
            typed_workspace_tool_receipt_for("write_file", &inside_args, workspace.path(), false)
                .is_some()
        );
        assert!(
            typed_workspace_tool_receipt_for_applied(
                "write_file",
                &inside_args,
                workspace.path(),
                false,
                false,
            )
            .is_none()
        );
        assert!(
            typed_workspace_tool_receipt_for(
                "str_replace",
                &serde_json::json!({"path": inside, "dry_run": true}),
                workspace.path(),
                false
            )
            .is_none()
        );
        assert!(
            typed_workspace_tool_receipt_for("write_file", &outside_args, workspace.path(), false)
                .is_none()
        );

        assert!(
            typed_workspace_observation_receipt_for(
                "read_file",
                &inside_args,
                workspace.path(),
                false
            )
            .is_some()
        );
        assert!(
            typed_workspace_observation_receipt_for(
                "read_file",
                &outside_args,
                workspace.path(),
                false
            )
            .is_none()
        );
        assert!(
            typed_workspace_observation_receipt_for(
                "read_file",
                &serde_json::json!({"path": "/tmp"}),
                Path::new("/tmp/workspace"),
                false
            )
            .is_none()
        );
        assert!(
            typed_workspace_tool_receipt_for(
                "write_file",
                &serde_json::json!({"path": "/tmp/workspace/out.txt"}),
                Path::new("/tmp/workspace"),
                false
            )
            .is_some()
        );
        assert!(
            typed_workspace_tool_receipt_for(
                "str_replace",
                &serde_json::json!({
                    "edits": [
                        {"path": "inside.txt", "old_str": "a", "new_str": "b"},
                        {"path": outside.path(), "old_str": "a", "new_str": "b"}
                    ],
                    "path": "inside.txt"
                }),
                workspace.path(),
                false
            )
            .is_none()
        );
        assert!(
            typed_workspace_tool_receipt_for_applied(
                "git",
                &serde_json::json!({"action": "commit", "message": "update"}),
                workspace.path(),
                false,
                true,
            )
            .is_none(),
            "removed tools cannot mint mutation evidence"
        );
        assert!(
            typed_workspace_tool_receipt_for_applied(
                "git",
                &serde_json::json!({"action": "status"}),
                workspace.path(),
                false,
                true,
            )
            .is_none(),
            "read-only git actions must not mint mutation evidence"
        );

        #[cfg(unix)]
        {
            let external_dir = tempfile::tempdir().expect("external");
            let external_file = external_dir.path().join("outside.txt");
            fs::write(&external_file, "outside").expect("external file");
            let link = workspace.path().join("link.txt");
            std::os::unix::fs::symlink(&external_file, &link).expect("symlink");
            assert!(
                typed_workspace_tool_receipt_for(
                    "write_file",
                    &serde_json::json!({"path": link}),
                    workspace.path(),
                    false
                )
                .is_none()
            );
            assert!(
                typed_workspace_observation_receipt_for(
                    "read_file",
                    &serde_json::json!({"path": link}),
                    workspace.path(),
                    false
                )
                .is_none()
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn bounded_probe_timeout_kills_the_probe_without_blocking_the_lease() {
        let started = Instant::now();
        let mut command = Command::new("sh");
        command.args(["-c", "sleep 2"]);
        assert!(run_bounded_probe(command, 1024, Duration::from_millis(20)).is_none());
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "probe timeout must not wait for the child command"
        );
    }

    #[test]
    fn missing_probe_binary_is_classified_as_non_git_for_manifest_fallback() {
        let command = Command::new("/definitely/missing/astra-git-probe");
        let output = run_bounded_probe(command, 1024, Duration::from_millis(50))
            .expect("missing executable is a normal non-git signal");
        assert!(!output.success);
        assert!(output.stdout.is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn git_probe_is_pinned_outside_model_controlled_path() {
        let command = hardened_git_command(Path::new("/tmp")).expect("trusted git installed");
        let program = command.get_program().to_string_lossy();
        assert!(
            program == "/usr/bin/git" || program == "/bin/git" || program == "/usr/local/bin/git",
            "observer must execute only a fixed system Git: {program}"
        );
        let path = command
            .get_envs()
            .find_map(|(key, value)| (key == std::ffi::OsStr::new("PATH")).then_some(value))
            .flatten()
            .expect("probe has an explicit minimal PATH");
        assert_eq!(path, std::ffi::OsStr::new(TRUSTED_GIT_PATH));
    }

    #[test]
    fn git_fingerprint_detects_change_inside_pre_dirty_path() {
        let temp = tempfile::tempdir().expect("tempdir");
        let run = |args: &[&str]| {
            let status = Command::new("git")
                .args(["-C", temp.path().to_str().unwrap()])
                .args(args)
                .status()
                .expect("git available");
            assert!(status.success(), "git command failed: {args:?}");
        };
        run(&["init", "-q"]);
        run(&["config", "user.email", "astra@example.invalid"]);
        run(&["config", "user.name", "Astra Test"]);
        fs::write(temp.path().join("tracked.txt"), "base").unwrap();
        run(&["add", "tracked.txt"]);
        run(&["commit", "-qm", "initial"]);

        // The path is already dirty before the observation window starts.
        fs::write(temp.path().join("tracked.txt"), "one!").unwrap();
        let before = WorkspaceFingerprint::capture(temp.path()).expect("git fingerprint");
        fs::write(temp.path().join("tracked.txt"), "two!").unwrap();
        let after = WorkspaceFingerprint::capture(temp.path()).expect("git fingerprint");
        assert!(before.changed_from(Some(after)));
    }

    #[test]
    fn git_fingerprint_detects_clean_commit_inside_bound_workspace() {
        let temp = tempfile::tempdir().expect("tempdir");
        let run = |args: &[&str]| {
            let status = Command::new("git")
                .args(["-C", temp.path().to_str().unwrap()])
                .args(args)
                .status()
                .expect("git available");
            assert!(status.success(), "git command failed: {args:?}");
        };
        run(&["init", "-q"]);
        run(&["config", "user.email", "astra@example.invalid"]);
        run(&["config", "user.name", "Astra Test"]);
        fs::write(temp.path().join("tracked.txt"), "base").unwrap();
        run(&["add", "tracked.txt"]);
        run(&["commit", "-qm", "initial"]);

        let before = WorkspaceFingerprint::capture(temp.path()).expect("git fingerprint");
        fs::write(temp.path().join("tracked.txt"), "committed").unwrap();
        run(&["add", "tracked.txt"]);
        run(&["commit", "-qm", "change"]);
        let after = WorkspaceFingerprint::capture(temp.path()).expect("git fingerprint");
        assert!(before.changed_from(Some(after)));
    }

    #[test]
    fn git_fingerprint_handles_unborn_head_and_detects_worktree_write() {
        let temp = tempfile::tempdir().expect("tempdir");
        let status = Command::new("git")
            .args(["-C", temp.path().to_str().unwrap(), "init", "-q"])
            .status()
            .expect("git available");
        assert!(status.success());

        let before = WorkspaceFingerprint::capture(temp.path()).expect("unborn git fingerprint");
        fs::write(temp.path().join("new.txt"), "created before first commit").unwrap();
        let after = WorkspaceFingerprint::capture(temp.path()).expect("unborn git fingerprint");
        assert!(before.changed_from(Some(after)));
    }

    #[test]
    fn git_fingerprint_handles_bound_subtree_missing_from_head() {
        let temp = tempfile::tempdir().expect("tempdir");
        let run = |args: &[&str]| {
            let status = Command::new("git")
                .args(["-C", temp.path().to_str().unwrap()])
                .args(args)
                .status()
                .expect("git available");
            assert!(status.success(), "git command failed: {args:?}");
        };
        run(&["init", "-q"]);
        run(&["config", "user.email", "astra@example.invalid"]);
        run(&["config", "user.name", "Astra Test"]);
        fs::create_dir(temp.path().join("tracked")).unwrap();
        fs::write(temp.path().join("tracked/base"), "base").unwrap();
        run(&["add", "."]);
        run(&["commit", "-qm", "initial"]);

        let bound = temp.path().join("generated");
        fs::create_dir(&bound).unwrap();
        let before = WorkspaceFingerprint::capture(&bound).expect("missing subtree fingerprint");
        fs::write(bound.join("artifact"), "generated").unwrap();
        let after = WorkspaceFingerprint::capture(&bound).expect("missing subtree fingerprint");
        assert!(before.changed_from(Some(after)));
    }

    #[tokio::test]
    async fn writer_epoch_marks_a_recursive_writer_even_when_bytes_are_restored() {
        let temp = tempfile::tempdir().expect("tempdir");
        fs::write(temp.path().join("stable"), "same").unwrap();
        let before = WorkspaceFingerprint::capture(temp.path()).expect("fingerprint");
        let writer =
            begin_workspace_writer_with_options(temp.path(), None, Duration::from_secs(120))
                .await
                .expect("writer registration");
        let during = WorkspaceFingerprint::capture(temp.path());
        drop(writer);
        let after = WorkspaceFingerprint::capture(temp.path()).expect("fingerprint");
        // A recursive writer overlaps both boundaries.  Its state transition
        // is intentionally not attributed to the surrounding Bash window,
        // even if bytes happen to be restored before the post snapshot.
        assert!(during.is_none());
        assert_eq!(
            before.compare_with(Some(&after)),
            WorkspaceFingerprintComparison::Unknown,
            "an epoch transition is not authoritative unchanged evidence"
        );
        assert!(!before.changed_from(Some(after)));
    }

    #[tokio::test]
    async fn unsettled_writer_quarantines_future_fingerprints() {
        let temp = tempfile::tempdir().expect("tempdir");
        fs::write(temp.path().join("stable"), "same").unwrap();
        let before = WorkspaceFingerprint::capture(temp.path()).expect("fingerprint");

        assert!(mark_workspace_observation_unsettled(temp.path()));
        drop(before);
        assert_eq!(
            workspace_observation_is_quarantined(temp.path()),
            Some(true)
        );
        assert_eq!(workspace_ownership_is_unsettled(temp.path()), Some(true));
        assert!(
            WorkspaceFingerprint::capture(temp.path()).is_none(),
            "an unowned descendant must make later observations fail closed"
        );
        assert!(
            acquire_workspace_observation_lease_with_options(
                temp.path(),
                None,
                Duration::from_secs(1)
            )
            .await
            .is_err(),
            "a writer whose descendants may still run must block later work admission"
        );
    }

    #[tokio::test]
    async fn persistent_ownership_marker_hydrates_a_fresh_process_state() {
        let temp = tempfile::tempdir().expect("tempdir");
        let key = workspace_binding_key(temp.path()).expect("workspace key");
        let marker = ownership_unsettled_marker_path(&key).expect("marker path");
        let _ = fs::remove_dir_all(&marker);
        assert!(persist_ownership_unsettled_markers(std::slice::from_ref(
            &key
        )));

        // A fresh process has no in-memory WriterEpochState. Reading the
        // binding must still hydrate the same sticky fence before a lease or
        // fingerprint can be admitted.
        let state = writer_epoch_state(temp.path()).expect("writer state");
        assert!(state.quarantined.load(std::sync::atomic::Ordering::Acquire));
        assert!(
            state
                .ownership_unsettled
                .load(std::sync::atomic::Ordering::Acquire)
        );
        assert!(WorkspaceFingerprint::capture(temp.path()).is_none());
        assert!(
            acquire_workspace_observation_lease_with_options(
                temp.path(),
                None,
                Duration::from_millis(20)
            )
            .await
            .is_err()
        );

        fs::remove_dir_all(marker).expect("remove test marker");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn confirmed_workspace_recovery_child() {
        let Some(root) = std::env::var_os("ASTRA_TEST_CONFIRMED_WORKSPACE_ROOT") else {
            return;
        };
        let root = Path::new(&root);
        assert_eq!(workspace_ownership_is_unsettled(root), Some(false));
        assert!(
            acquire_workspace_mutation_lease_with_options(root, None, Duration::from_secs(1))
                .await
                .is_ok()
        );
        assert_eq!(workspace_ownership_is_unsettled(root), Some(false));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn replace_unsettled_fence_in_child() {
        let Some(root) = std::env::var_os("ASTRA_TEST_REPLACE_UNSETTLED_ROOT") else {
            return;
        };
        let root = Path::new(&root);
        confirm_workspace_stopped(root).await.unwrap();
        assert!(mark_workspace_observation_unsettled(root));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn add_unsettled_fence_in_child() {
        let Some(root) = std::env::var_os("ASTRA_TEST_ADD_UNSETTLED_ROOT") else {
            return;
        };
        assert!(mark_workspace_observation_unsettled(Path::new(&root)));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn confirmation_preserves_an_incident_added_by_another_process() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        assert!(mark_workspace_observation_unsettled(root));
        let old_confirmation = begin_workspace_recovery(root).await.unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "workspace_observation::tests::add_unsettled_fence_in_child",
            ])
            .env("ASTRA_TEST_ADD_UNSETTLED_ROOT", root)
            .status()
            .unwrap();
        assert!(status.success());
        assert!(old_confirmation.confirm().await.is_err());
        assert_eq!(workspace_ownership_is_unsettled(root), Some(true));
        confirm_workspace_stopped(root).await.unwrap();
        assert_eq!(workspace_ownership_is_unsettled(root), Some(false));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stale_confirmation_does_not_clear_a_new_process_fence() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        assert!(mark_workspace_observation_unsettled(root));
        let old_confirmation = begin_workspace_recovery(root).await.unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "workspace_observation::tests::replace_unsettled_fence_in_child",
            ])
            .env("ASTRA_TEST_REPLACE_UNSETTLED_ROOT", root)
            .status()
            .unwrap();
        assert!(status.success());
        assert!(old_confirmation.confirm().await.is_err());
        assert_eq!(workspace_ownership_is_unsettled(root), Some(true));
        confirm_workspace_stopped(root).await.unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn confirmed_workspace_recovery_unblocks_the_current_and_fresh_process() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        assert!(mark_workspace_observation_unsettled(root));
        assert!(
            acquire_workspace_mutation_lease_with_options(root, None, Duration::from_secs(1))
                .await
                .is_err()
        );
        confirm_workspace_stopped(root).await.unwrap();
        assert_eq!(workspace_ownership_is_unsettled(root), Some(false));
        assert!(
            acquire_workspace_mutation_lease_with_options(root, None, Duration::from_secs(1))
                .await
                .is_ok()
        );
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "workspace_observation::tests::confirmed_workspace_recovery_child",
            ])
            .env("ASTRA_TEST_CONFIRMED_WORKSPACE_ROOT", root)
            .status()
            .unwrap();
        assert!(child.success());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn confirmation_does_not_clear_new_uncertainty() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        assert!(mark_workspace_observation_unsettled(root));
        let recovery = begin_workspace_recovery(root).await.unwrap();
        assert!(mark_workspace_observation_unsettled(root));
        assert!(recovery.confirm().await.is_err());
        assert_eq!(workspace_ownership_is_unsettled(root), Some(true));
        confirm_workspace_stopped(root).await.unwrap();
        assert_eq!(workspace_ownership_is_unsettled(root), Some(false));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn dropping_workspace_admission_releases_its_locks() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let (specifications, _) =
            workspace_coordination_lock_specs(root, CoordinationLockKind::Observation).unwrap();
        let held = acquire_cross_process_lock_async(
            specifications[0].clone(),
            CrossProcessLockMode::Exclusive,
            None,
            Duration::from_secs(1),
        )
        .await
        .unwrap();
        let task_root = root.to_path_buf();
        let mut task = tokio::spawn(async move {
            acquire_workspace_mutation_lease_with_options(&task_root, None, Duration::from_secs(5))
                .await
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut task)
                .await
                .is_err()
        );
        task.abort();
        let _ = task.await;
        drop(held);
        assert!(
            acquire_workspace_mutation_lease_with_options(root, None, Duration::from_secs(1))
                .await
                .is_ok(),
            "a dropped admission must not strand later workspace work"
        );
    }

    #[test]
    fn missing_root_has_no_fingerprint() {
        let root = tempfile::tempdir().unwrap();
        assert!(WorkspaceFingerprint::capture(&root.path().join("missing")).is_none());
    }

    #[tokio::test]
    async fn foreground_receipt_quarantines_attribution_without_blocking_completion() {
        let temp = tempfile::tempdir().unwrap();
        assert!(quarantine_after_weak_receipt(
            temp.path(),
            Some(FOREGROUND_PROCESS_GROUP_OWNERSHIP)
        ));
        assert_eq!(
            workspace_observation_is_quarantined(temp.path()),
            Some(true)
        );
        assert_eq!(workspace_ownership_is_unsettled(temp.path()), Some(false));
        assert!(
            WorkspaceFingerprint::capture(temp.path()).is_none(),
            "later calls must not receive a potentially misattributed fingerprint"
        );
        let lease = acquire_workspace_observation_lease_with_options(
            temp.path(),
            None,
            Duration::from_secs(1),
        )
        .await
        .expect("attribution quarantine must not disable workspace coordination");
        assert!(
            lease.coordination_integrity_valid(),
            "the workspace lock remains a valid serialization authority"
        );
        assert!(
            !lease.receipt_authority_valid(),
            "quarantine revokes receipts even when a later lease is healthy"
        );
        drop(lease);
        assert!(!quarantine_after_weak_receipt(
            temp.path(),
            Some(INVOCATION_CGROUP_OWNERSHIP)
        ));
    }

    #[tokio::test]
    async fn unsettled_writer_keeps_quarantine_when_bound_root_disappears() {
        let parent = tempfile::tempdir().expect("parent tempdir");
        let root = parent.path().join("workspace");
        fs::create_dir(&root).expect("workspace");
        let other = tempfile::tempdir().expect("other tempdir");
        let writer = begin_workspace_writer_with_options(&root, None, Duration::from_secs(120))
            .await
            .expect("writer registration");

        fs::remove_dir_all(&root).expect("remove workspace during invocation");
        assert!(mark_workspace_observation_unsettled(&root));
        drop(writer);

        assert_eq!(workspace_observation_is_quarantined(&root), Some(true));
        assert!(WorkspaceFingerprint::capture(&root).is_none());
        assert_eq!(
            workspace_observation_is_quarantined(other.path()),
            Some(false)
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn confirmation_clears_known_aliases_of_same_workspace() {
        use std::os::unix::fs::symlink;

        let parent = tempfile::tempdir().unwrap();
        let root = parent.path().join("workspace");
        let alias = parent.path().join("alias");
        fs::create_dir(&root).unwrap();
        symlink(&root, &alias).unwrap();
        assert!(mark_workspace_observation_unsettled(&alias));
        confirm_workspace_stopped(&root).await.unwrap();
        assert_eq!(workspace_ownership_is_unsettled(&root), Some(false));
        assert_eq!(workspace_ownership_is_unsettled(&alias), Some(false));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn confirmation_clears_alias_from_a_different_process() {
        use std::os::unix::fs::symlink;

        let parent = tempfile::tempdir().unwrap();
        let root = parent.path().join("workspace");
        fs::create_dir(&root).unwrap();
        let root = root.canonicalize().unwrap();
        let alias = parent.path().join("alias");
        symlink(&root, &alias).unwrap();
        let child = |test: &str, env: &str| {
            assert!(
                std::process::Command::new(std::env::current_exe().unwrap())
                    .args(["--exact", &format!("workspace_observation::tests::{test}")])
                    .env(env, &alias)
                    .status()
                    .unwrap()
                    .success()
            );
        };
        let mark_in_child = || {
            child(
                "add_unsettled_fence_in_child",
                "ASTRA_TEST_ADD_UNSETTLED_ROOT",
            )
        };
        let check_in_child = || {
            child(
                "confirmed_workspace_recovery_child",
                "ASTRA_TEST_CONFIRMED_WORKSPACE_ROOT",
            )
        };
        mark_in_child();
        confirm_workspace_stopped(&root).await.unwrap();
        check_in_child();

        mark_in_child();
        let old_confirmation = begin_workspace_recovery(&root).await.unwrap();
        mark_in_child();
        assert!(old_confirmation.confirm().await.is_err());
        assert_eq!(workspace_ownership_is_unsettled(&alias), Some(true));
        confirm_workspace_stopped(&root).await.unwrap();
        check_in_child();

        // A reused alias can carry incidents for two different workspaces.
        // Confirming the old one must not clear the new one's incident.
        mark_in_child();
        let replacement = parent.path().join("replacement");
        fs::create_dir(&replacement).unwrap();
        let replacement = replacement.canonicalize().unwrap();
        fs::remove_file(&alias).unwrap();
        symlink(&replacement, &alias).unwrap();
        assert_eq!(workspace_ownership_is_unsettled(&alias), Some(true));
        mark_in_child();
        confirm_workspace_stopped(&root).await.unwrap();
        assert_eq!(workspace_ownership_is_unsettled(&alias), Some(true));
        confirm_workspace_stopped(&replacement).await.unwrap();
        check_in_child();

        // Confirming the new target first must not settle the old target.
        fs::remove_file(&alias).unwrap();
        symlink(&root, &alias).unwrap();
        mark_in_child();
        fs::remove_file(&alias).unwrap();
        symlink(&replacement, &alias).unwrap();
        mark_in_child();
        confirm_workspace_stopped(&replacement).await.unwrap();
        assert_eq!(workspace_ownership_is_unsettled(&root), Some(true));
        assert_eq!(workspace_ownership_is_unsettled(&alias), Some(true));
        confirm_workspace_stopped(&root).await.unwrap();
        check_in_child();
    }

    #[cfg(unix)]
    #[test]
    fn alias_stays_fenced_if_canonical_marker_cannot_be_written() {
        let temp = tempfile::tempdir().unwrap();
        let canonical = temp.path().join("canonical");
        let alias = temp.path().join("alias");
        let canonical_marker = ownership_unsettled_marker_path(&canonical).unwrap();
        let alias_marker = ownership_unsettled_marker_path(&alias).unwrap();
        fs::write(&canonical_marker, "not a directory").unwrap();
        assert!(!persist_ownership_unsettled_markers(&[
            canonical,
            alias.clone()
        ]));
        assert!(ownership_unsettled_marker_exists(&alias));
        fs::remove_file(canonical_marker).unwrap();
        fs::remove_dir_all(alias_marker).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn alias_stays_fenced_if_canonical_marker_disappears() {
        let temp = tempfile::tempdir().unwrap();
        let canonical = temp.path().join("canonical");
        let alias = temp.path().join("alias");
        let canonical_marker = ownership_unsettled_marker_path(&canonical).unwrap();
        let alias_marker = ownership_unsettled_marker_path(&alias).unwrap();
        assert!(persist_ownership_unsettled_markers(&[
            canonical,
            alias.clone()
        ]));
        fs::remove_dir_all(canonical_marker).unwrap();
        assert!(ownership_unsettled_marker_exists(&alias));
        fs::remove_dir_all(alias_marker).unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn unrelated_confirmation_cannot_release_an_alias_after_marker_replacement() {
        use std::os::unix::fs::symlink;

        let parent = tempfile::tempdir().unwrap();
        let root = parent.path().join("workspace");
        fs::create_dir(&root).unwrap();
        let root = root.canonicalize().unwrap();
        let alias = parent.path().join("alias");
        symlink(&root, &alias).unwrap();

        assert!(mark_workspace_observation_unsettled(&alias));
        fs::remove_dir_all(ownership_unsettled_marker_path(&root).unwrap()).unwrap();
        assert!(persist_ownership_unsettled_markers(std::slice::from_ref(
            &root
        )));
        confirm_workspace_stopped(&root).await.unwrap();
        assert_eq!(workspace_ownership_is_unsettled(&alias), Some(true));

        // Explicit confirmation through the surviving alias still recovers it.
        confirm_workspace_stopped(&alias).await.unwrap();
        assert_eq!(workspace_ownership_is_unsettled(&alias), Some(false));
    }

    #[cfg(unix)]
    #[test]
    fn malformed_alias_incident_stays_fenced() {
        let temp = tempfile::tempdir().unwrap();
        let canonical = temp.path().join("canonical");
        let alias = temp.path().join("alias");
        let canonical_marker = ownership_unsettled_marker_path(&canonical).unwrap();
        let alias_marker = ownership_unsettled_marker_path(&alias).unwrap();
        assert!(persist_ownership_unsettled_markers(&[
            canonical,
            alias.clone()
        ]));
        let incident = fs::read_dir(&alias_marker)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let name = incident.file_name().unwrap();
        fs::remove_file(canonical_marker.join(name)).unwrap();
        fs::write(canonical_marker.join(".cleared"), "").unwrap();
        fs::remove_file(&incident).unwrap();
        fs::create_dir(&incident).unwrap();
        assert!(ownership_unsettled_marker_exists(&alias));
        fs::remove_dir_all(canonical_marker).unwrap();
        fs::remove_dir_all(alias_marker).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn another_or_foreign_incident_cannot_forge_alias_confirmation() {
        // The incident and its alias must share a filesystem for hard_link.
        let temp = tempfile::tempdir_in(stable_coordination_root().unwrap()).unwrap();
        let canonical = temp.path().join("canonical");
        let alias = temp.path().join("alias");
        let canonical_marker = ownership_unsettled_marker_path(&canonical).unwrap();
        let alias_marker = ownership_unsettled_marker_path(&alias).unwrap();
        assert!(persist_ownership_unsettled_markers(&[
            canonical,
            alias.clone()
        ]));
        let alias_file = fs::read_dir(&alias_marker)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let expected_name = alias_file.file_name().unwrap().to_str().unwrap();
        let (digest, owner) = incident_identity(expected_name).unwrap();

        // A confirmed file for another incident must not be reusable by renaming.
        let other_name = format!("{digest}_{owner}_{}", uuid::Uuid::new_v4());
        let other = temp.path().join(&other_name);
        fs::write(&other, format!("C{other_name}")).unwrap();
        fs::remove_file(&alias_file).unwrap();
        fs::hard_link(&other, &alias_file).unwrap();
        fs::remove_dir_all(&canonical_marker).unwrap();
        assert!(ownership_unsettled_marker_exists(&alias));

        // A different UID cannot pre-create a completed record for this UID.
        let foreign_name = format!(
            "{digest}_{}_{}",
            owner.wrapping_add(1),
            uuid::Uuid::new_v4()
        );
        let foreign_file = alias_marker.join(&foreign_name);
        fs::write(&foreign_file, format!("C{foreign_name}")).unwrap();
        assert!(read_incident(&foreign_file).is_err());
        fs::remove_dir_all(alias_marker).unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn unsettled_writer_keeps_identity_when_symlink_binding_is_repointed() {
        use std::os::unix::fs::symlink;

        let parent = tempfile::tempdir().expect("parent tempdir");
        let first = parent.path().join("first");
        let second = parent.path().join("second");
        let link = parent.path().join("bound");
        fs::create_dir(&first).expect("first workspace");
        fs::create_dir(&second).expect("second workspace");
        symlink(&first, &link).expect("initial binding");
        let writer = begin_workspace_writer_with_options(&link, None, Duration::from_secs(120))
            .await
            .expect("writer registration");

        fs::remove_file(&link).expect("remove old binding");
        symlink(&second, &link).expect("repoint binding");
        assert!(mark_workspace_observation_unsettled(&link));
        drop(writer);

        assert_eq!(workspace_observation_is_quarantined(&link), Some(true));
        assert_eq!(workspace_observation_is_quarantined(&first), Some(true));
        assert_eq!(workspace_observation_is_quarantined(&second), Some(true));
    }

    #[tokio::test]
    async fn lease_wait_honors_cancellation_and_can_be_reacquired() {
        let temp = tempfile::tempdir().expect("tempdir");
        let first = acquire_workspace_observation_lease_with_options(
            temp.path(),
            None,
            Duration::from_secs(120),
        )
        .await
        .expect("first lease");
        let cancel = CancellationToken::new();
        let root = temp.path().to_path_buf();
        let waiter_cancel = cancel.clone();
        let waiter = tokio::spawn(async move {
            acquire_workspace_observation_lease_with_options(
                &root,
                Some(&waiter_cancel),
                Duration::from_secs(30),
            )
            .await
            .is_ok()
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        cancel.cancel();
        let acquired = tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .expect("cancelled lease waiter must return")
            .expect("waiter task");
        assert!(!acquired);
        drop(first);
        assert!(
            tokio::time::timeout(
                Duration::from_secs(1),
                acquire_workspace_observation_lease_with_options(
                    temp.path(),
                    None,
                    Duration::from_millis(100),
                ),
            )
            .await
            .expect("lease reacquisition timeout")
            .is_ok()
        );
    }

    #[tokio::test]
    async fn workspace_observation_lease_serializes_other_astra_process_writers() {
        let temp = tempfile::tempdir().expect("tempdir");
        let mutation_marker = temp.path().join("typed-writer");
        let recursive_marker = temp.path().join("recursive-writer");
        let lease = acquire_workspace_observation_lease_with_options(
            temp.path(),
            None,
            Duration::from_secs(1),
        )
        .await
        .expect("parent lease");

        let spawn_helper = |mode: &str, marker: &Path| {
            Command::new(std::env::current_exe().expect("current test executable"))
            .arg("workspace_observation::tests::cross_process_workspace_observation_lease_helper")
            .arg("--exact")
            .arg("--nocapture")
            .env(CROSS_PROCESS_LEASE_HELPER_ENV, temp.path())
                .env(CROSS_PROCESS_LEASE_MARKER_ENV, marker)
                .env(CROSS_PROCESS_LEASE_MODE_ENV, mode)
            .spawn()
                .expect("spawn second Astra process")
        };
        let mut mutation_child = spawn_helper("mutation", &mutation_marker);
        let mut recursive_child = spawn_helper("recursive-writer", &recursive_marker);

        std::thread::sleep(Duration::from_millis(150));
        assert!(
            !mutation_marker.exists(),
            "a typed writer must wait outside the parent's observation window"
        );
        assert!(
            !recursive_marker.exists(),
            "run_script's recursive writer must wait outside the parent's observation window"
        );
        drop(lease);

        let deadline = Instant::now() + Duration::from_secs(5);
        while (!mutation_marker.exists() || !recursive_marker.exists()) && Instant::now() < deadline
        {
            std::thread::sleep(Duration::from_millis(10));
        }
        for (child, label) in [
            (&mut mutation_child, "mutation"),
            (&mut recursive_child, "recursive writer"),
        ] {
            let status = child.wait().expect("wait for lease helper");
            assert!(status.success(), "{label} helper failed: {status}");
        }
        assert_eq!(
            fs::read_to_string(mutation_marker).unwrap(),
            "owned by mutation"
        );
        assert_eq!(
            fs::read_to_string(recursive_marker).unwrap(),
            "owned by recursive writer"
        );
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[tokio::test]
    async fn same_uid_lock_replacement_cannot_admit_a_second_process_generation() {
        use std::os::unix::fs::PermissionsExt;

        let temp = tempfile::tempdir().expect("tempdir");
        let marker = temp.path().join("second-generation-writer");
        let lease = acquire_workspace_observation_lease_with_options(
            temp.path(),
            None,
            Duration::from_secs(1),
        )
        .await
        .expect("first generation");
        let lock_path = lease.locks[0].path.clone();
        fs::remove_file(&lock_path).unwrap();
        let replacement = fs::OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&lock_path)
            .unwrap();
        replacement
            .set_permissions(fs::Permissions::from_mode(0o600))
            .unwrap();
        drop(replacement);

        let mut child = Command::new(std::env::current_exe().unwrap())
            .arg("workspace_observation::tests::cross_process_workspace_observation_lease_helper")
            .arg("--exact")
            .arg("--nocapture")
            .env(CROSS_PROCESS_LEASE_HELPER_ENV, temp.path())
            .env(CROSS_PROCESS_LEASE_MARKER_ENV, &marker)
            .env(CROSS_PROCESS_LEASE_MODE_ENV, "mutation")
            .spawn()
            .unwrap();
        std::thread::sleep(Duration::from_millis(150));
        assert!(
            !marker.exists(),
            "a replacement file inode must not create a simultaneous kernel lock generation"
        );
        assert!(!lease.integrity_valid());
        drop(lease);

        assert!(child.wait().unwrap().success());
        assert_eq!(fs::read_to_string(marker).unwrap(), "owned by mutation");
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[tokio::test]
    async fn untrusted_kernel_prebind_wait_is_cancelable_and_never_authoritative() {
        let temp = tempfile::tempdir().expect("tempdir");
        let (specifications, _) =
            workspace_coordination_lock_specs(temp.path(), CoordinationLockKind::Observation)
                .unwrap();
        let blocker =
            try_acquire_kernel_coordination_namespace(&specifications[0].kernel_namespace_key)
                .unwrap()
                .expect("simulated foreign prebind");
        let cancel = CancellationToken::new();
        let trigger = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            trigger.cancel();
        });

        assert!(
            acquire_workspace_observation_lease_with_options(
                temp.path(),
                Some(&cancel),
                Duration::from_secs(30),
            )
            .await
            .is_err(),
            "an existing kernel name is only contention and never trusted authority"
        );
        drop(blocker);
        assert!(
            acquire_workspace_observation_lease_with_options(
                temp.path(),
                None,
                Duration::from_secs(1),
            )
            .await
            .is_ok(),
            "cancellation must release the in-process gate for a later clean acquisition"
        );
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[tokio::test]
    async fn kernel_namespace_is_released_by_holder_crash_and_restart() {
        let temp = tempfile::tempdir().expect("tempdir");
        let marker = temp.path().join("kernel-holder-ready");
        let mut child = Command::new(std::env::current_exe().unwrap())
            .arg("workspace_observation::tests::cross_process_workspace_observation_lease_helper")
            .arg("--exact")
            .arg("--nocapture")
            .env(CROSS_PROCESS_LEASE_HELPER_ENV, temp.path())
            .env(CROSS_PROCESS_LEASE_MARKER_ENV, &marker)
            .env(CROSS_PROCESS_LEASE_MODE_ENV, "kernel-namespace-holder")
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while !marker.exists() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(marker.exists(), "holder did not bind its kernel namespace");
        assert!(
            acquire_workspace_observation_lease_with_options(
                temp.path(),
                None,
                Duration::from_millis(50)
            )
            .await
            .is_err()
        );

        child.kill().unwrap();
        let _ = child.wait().unwrap();
        assert!(
            acquire_workspace_observation_lease_with_options(
                temp.path(),
                None,
                Duration::from_secs(1)
            )
            .await
            .is_ok(),
            "kernel-owned names must disappear when a holder crashes"
        );
    }

    #[tokio::test]
    async fn opaque_writer_is_exclusive_and_wait_is_cancelable() {
        let temp = tempfile::tempdir().expect("tempdir");
        let writer = begin_workspace_writer_with_options(temp.path(), None, Duration::from_secs(1))
            .await
            .expect("opaque writer");
        let nested = acquire_workspace_mutation_lease_with_options(
            temp.path(),
            None,
            Duration::from_millis(100),
        )
        .await;
        assert!(
            nested.is_err(),
            "only the authenticated task-local RPC route may reuse an opaque writer lease"
        );
        assert!(
            begin_workspace_writer_with_options(temp.path(), None, Duration::from_millis(50),)
                .await
                .is_err(),
            "two top-level run_script writers must mutually exclude"
        );

        let cancel = CancellationToken::new();
        let waiter_cancel = cancel.clone();
        let root = temp.path().to_path_buf();
        let waiter = tokio::spawn(async move {
            begin_workspace_writer_with_options(
                &root,
                Some(&waiter_cancel),
                Duration::from_secs(30),
            )
            .await
            .is_ok()
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        cancel.cancel();
        assert!(
            !tokio::time::timeout(Duration::from_secs(1), waiter)
                .await
                .expect("cancelled barrier waiter timeout")
                .expect("barrier waiter task")
        );
        drop(writer);
    }

    #[tokio::test]
    async fn coordination_files_are_stable_external_and_do_not_create_a_manifest_delta() {
        let temp = tempfile::tempdir().expect("tempdir");
        let before = WorkspaceFingerprint::capture(temp.path()).expect("before fingerprint");
        let lease = acquire_workspace_observation_lease_with_options(
            temp.path(),
            None,
            Duration::from_secs(1),
        )
        .await
        .expect("stable external lease");

        assert!(!temp.path().join(".astra").exists());
        assert!(!lease.locks.is_empty());
        let coordination_root = stable_coordination_root().expect("stable coordination root");
        assert!(
            lease
                .locks
                .iter()
                .all(|lock| lock.path.starts_with(&coordination_root)),
            "coordination files must be outside the tool-writable workspace"
        );
        assert!(lease.integrity_valid());
        let after = WorkspaceFingerprint::capture(temp.path()).expect("after fingerprint");
        assert!(
            !before.changed_from(Some(after)),
            "internal lock creation must not look like a user workspace mutation"
        );

        #[cfg(unix)]
        assert!(stable_coordination_root().is_some());
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[tokio::test]
    async fn unrelated_sticky_root_activity_does_not_revoke_generation() {
        let workspace = tempfile::tempdir().expect("workspace");
        let lease = acquire_workspace_observation_lease_with_options(
            workspace.path(),
            None,
            Duration::from_secs(1),
        )
        .await
        .expect("lease");

        let unrelated =
            tempfile::tempdir_in(stable_coordination_root().expect("stable coordination root"))
                .expect("unrelated tempdir");
        fs::write(unrelated.path().join("traffic"), "unrelated").unwrap();
        drop(unrelated);

        assert!(
            lease.integrity_valid(),
            "activity in the privileged shared ancestor must not revoke an unrelated workspace"
        );
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[tokio::test]
    async fn ordinary_workspace_write_preserves_generation_integrity() {
        let workspace = tempfile::tempdir().expect("workspace");
        let lease = acquire_workspace_observation_lease_with_options(
            workspace.path(),
            None,
            Duration::from_secs(1),
        )
        .await
        .expect("lease");

        fs::write(workspace.path().join("result.txt"), "committed").unwrap();

        assert!(
            lease.integrity_valid(),
            "a tool-owned child-path mutation is the receipt payload, not a binding replacement"
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn three_hundred_distinct_workspace_leases_share_one_inotify_instance() {
        fn inotify_fd_count() -> usize {
            fs::read_dir("/proc/self/fd")
                .expect("Linux proc fd directory")
                .filter_map(Result::ok)
                .filter_map(|entry| fs::read_link(entry.path()).ok())
                .filter(|target| target.as_os_str() == "anon_inode:inotify")
                .count()
        }

        let parent = tempfile::tempdir().expect("workspace parent");
        let roots = (0..300)
            .map(|index| {
                let root = parent.path().join(format!("workspace-{index:03}"));
                fs::create_dir(&root).expect("create distinct workspace");
                root
            })
            .collect::<Vec<_>>();
        let inotify_before = inotify_fd_count();
        let starting_line = Arc::new(tokio::sync::Barrier::new(roots.len() + 1));
        let mut acquisitions = tokio::task::JoinSet::new();
        for root in &roots {
            let root = root.clone();
            let starting_line = starting_line.clone();
            acquisitions.spawn(async move {
                starting_line.wait().await;
                acquire_workspace_observation_lease_with_options(
                    &root,
                    None,
                    Duration::from_secs(10),
                )
                .await
            });
        }
        starting_line.wait().await;
        let started = Instant::now();
        let mut leases = Vec::with_capacity(roots.len());
        while let Some(result) = acquisitions.join_next().await {
            if let Ok(lease) = result.expect("concurrent lease task must not panic") {
                leases.push(lease);
            }
        }

        assert_eq!(
            leases.len(),
            roots.len(),
            "300 independent users/workspaces must not exhaust the host's per-user inotify-instance budget"
        );
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "300 simultaneous workspace admissions must complete within the shared latency budget"
        );
        assert!(
            leases
                .iter()
                .all(WorkspaceObservationLease::integrity_valid),
            "every concurrently-held workspace generation must retain receipt authority"
        );
        assert!(
            inotify_fd_count() <= inotify_before.saturating_add(1),
            "workspace leases must multiplex one process-level inotify instance"
        );
        let (active_subscriptions, active_watch_paths) = generation_watch_registry()
            .expect("process-level watcher")
            .stats()
            .expect("watcher stats");
        assert!(active_subscriptions >= 300, "all leases must be registered");
        assert!(
            active_watch_paths <= MAX_ACTIVE_GENERATION_WATCH_PATHS,
            "the process watcher must enforce its explicit active-path bound"
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn multiplexed_watch_registration_cancellation_is_prompt_and_leaves_no_authority() {
        let workspace = tempfile::tempdir().expect("workspace");
        let path = workspace.path().to_path_buf();
        let cancel = CancellationToken::new();
        cancel.cancel();
        let registry = GenerationWatchRegistry::start().expect("isolated process watcher");
        let started = Instant::now();
        let error = registry
            .register(
                vec![GenerationWatchSpec {
                    path: path.clone(),
                    mask: libc::IN_DELETE_SELF | libc::IN_MOVE_SELF,
                }],
                Some(&cancel),
            )
            .err()
            .expect("cancelled registration must grant no authority");

        assert_eq!(error.kind(), std::io::ErrorKind::Interrupted);
        assert!(
            started.elapsed() < Duration::from_millis(100),
            "watch registration cancellation must not wait for the control timeout"
        );
        assert_eq!(
            registry.contains_path(path),
            Some(false),
            "a cancelled registration must be retired before the next control-plane fence"
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn cancel_after_watch_admission_before_consumption_retires_to_baseline() {
        let workspace = tempfile::tempdir().expect("workspace");
        let registry = GenerationWatchRegistry::start().expect("isolated process watcher");
        let baseline = registry.stats().expect("baseline stats");
        let cancelled = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (reply, response) = mpsc::sync_channel(1);
        registry
            .commands
            .send(GenerationWatchCommand::Register {
                specifications: vec![GenerationWatchSpec {
                    path: workspace.path().to_path_buf(),
                    mask: libc::IN_DELETE_SELF | libc::IN_MOVE_SELF,
                }],
                tampered: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                cancelled: cancelled.clone(),
                retire_commands: registry.commands.clone(),
                alive: registry.alive.clone(),
                reply,
            })
            .expect("queue provisional admission");
        let admitted = registry.stats().expect("admission fence");
        assert_eq!(admitted.0, baseline.0 + 1, "one provisional subscription");
        cancelled.store(true, std::sync::atomic::Ordering::Release);
        drop(response);

        assert_eq!(
            registry.stats(),
            Some(baseline),
            "dropping a cancelled, admitted-but-unconsumed response must synchronously retire its ID before later control-plane observations"
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn multiplexed_watch_capacity_failure_is_bounded_and_diagnostic() {
        use std::os::fd::FromRawFd;

        let raw_fd = unsafe { libc::inotify_init1(libc::IN_CLOEXEC | libc::IN_NONBLOCK) };
        assert!(
            raw_fd >= 0,
            "test inotify instance: {}",
            std::io::Error::last_os_error()
        );
        let fd = unsafe { std::os::fd::OwnedFd::from_raw_fd(raw_fd) };
        let mut worker = GenerationWatchWorker::new(fd);
        for index in 0..MAX_ACTIVE_GENERATION_WATCH_PATHS {
            worker
                .descriptor_by_path
                .insert(PathBuf::from(format!("/capacity/{index}")), index as i32);
        }
        let error = worker
            .register(
                vec![GenerationWatchSpec {
                    path: PathBuf::from("/capacity/overflow"),
                    mask: libc::IN_DELETE_SELF,
                }],
                Arc::new(std::sync::atomic::AtomicBool::new(false)),
            )
            .expect_err("capacity overflow must fail closed");

        assert!(error.contains("capacity exceeded"), "{error}");
        assert!(
            error.contains(&format!("active_paths={MAX_ACTIVE_GENERATION_WATCH_PATHS}")),
            "{error}"
        );
        assert!(error.contains("requested_new_paths=1"), "{error}");
        assert!(
            error.contains(&format!("limit={MAX_ACTIVE_GENERATION_WATCH_PATHS}")),
            "{error}"
        );
        assert!(worker.subscriptions.is_empty());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn multiplexed_watch_overflow_and_worker_exit_revoke_all_authority() {
        use std::os::fd::FromRawFd;

        let raw_fd = unsafe { libc::inotify_init1(libc::IN_CLOEXEC | libc::IN_NONBLOCK) };
        assert!(raw_fd >= 0, "test inotify instance");
        let fd = unsafe { std::os::fd::OwnedFd::from_raw_fd(raw_fd) };
        let mut worker = GenerationWatchWorker::new(fd);
        let overflow_authority = Arc::new(std::sync::atomic::AtomicBool::new(false));
        worker.subscriptions.insert(
            1,
            ActiveGenerationSubscription {
                tampered: overflow_authority.clone(),
                watches: Vec::new(),
            },
        );
        worker.apply_event(-1, libc::IN_Q_OVERFLOW);
        assert!(
            overflow_authority.load(std::sync::atomic::Ordering::Acquire),
            "an overflow must revoke every active subscription"
        );

        let (commands, receiver) = mpsc::channel();
        drop(receiver);
        let exited_registry = Arc::new(GenerationWatchRegistry {
            commands,
            alive: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        });
        let exited_subscription = GenerationWatchSubscription {
            id: 1,
            tampered: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            registry: exited_registry,
        };
        assert!(
            !exited_subscription.is_untampered(),
            "a dead watcher cannot retain receipt authority"
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn retired_watch_events_do_not_contaminate_the_next_generation() {
        let directory = tempfile::tempdir().expect("watch directory");
        let retired_path = directory.path().join("retired");
        let current_path = directory.path().join("current");
        fs::write(&retired_path, "old").expect("retired file");
        fs::write(&current_path, "new").expect("current file");
        let registry = GenerationWatchRegistry::start().expect("private watcher");
        let retired = registry
            .register(
                vec![GenerationWatchSpec {
                    path: retired_path.clone(),
                    mask: libc::IN_ATTRIB | libc::IN_DELETE_SELF | libc::IN_MOVE_SELF,
                }],
                None,
            )
            .expect("retired generation");
        drop(retired);
        registry.stats().expect("retirement fence");

        let current = registry
            .register(
                vec![GenerationWatchSpec {
                    path: current_path.clone(),
                    mask: libc::IN_ATTRIB | libc::IN_DELETE_SELF | libc::IN_MOVE_SELF,
                }],
                None,
            )
            .expect("current generation");
        fs::remove_file(retired_path).expect("mutate retired generation");
        assert!(
            current.is_untampered(),
            "retired events must be drained before descriptor reuse can authorize a new generation"
        );
        fs::remove_file(current_path).expect("mutate current generation");
        assert!(
            !current.is_untampered(),
            "the current generation must still receive its own terminal event"
        );
    }

    #[tokio::test]
    async fn git_fingerprint_excludes_workspace_coordination_files() {
        let temp = tempfile::tempdir().expect("tempdir");
        let run = |args: &[&str]| {
            assert!(
                Command::new("git")
                    .args(["-C", temp.path().to_str().unwrap()])
                    .args(args)
                    .status()
                    .expect("git available")
                    .success()
            );
        };
        run(&["init", "-q"]);
        run(&["config", "user.email", "astra@example.invalid"]);
        run(&["config", "user.name", "Astra Test"]);
        fs::write(temp.path().join("tracked"), "base").unwrap();
        run(&["add", "tracked"]);
        run(&["commit", "-qm", "initial"]);

        let before = WorkspaceFingerprint::capture(temp.path()).expect("before fingerprint");
        let _lease = acquire_workspace_observation_lease_with_options(
            temp.path(),
            None,
            Duration::from_secs(1),
        )
        .await
        .expect("workspace-local lease");
        let after = WorkspaceFingerprint::capture(temp.path()).expect("after fingerprint");
        assert!(!before.changed_from(Some(after)));

        let capture_directory = temp.path().join("astra-bash-outputs");
        fs::create_dir(&capture_directory).expect("capture directory");
        fs::write(capture_directory.join("capture.stdout"), "generated").expect("capture");
        let after_capture = WorkspaceFingerprint::capture(temp.path()).expect("after capture");
        assert!(before.changed_from(Some(after_capture.clone())));

        let nested = temp.path().join("user-data/astra-bash-outputs");
        fs::create_dir_all(&nested).expect("user directory");
        fs::write(nested.join("notes.txt"), "user content").expect("user content");
        let after_user = WorkspaceFingerprint::capture(temp.path()).expect("after user change");
        assert!(after_capture.changed_from(Some(after_user)));
    }

    #[test]
    fn similarly_named_user_directory_is_observed_in_manifest() {
        let temp = tempfile::tempdir().expect("tempdir");
        let before = WorkspaceFingerprint::capture(temp.path()).expect("baseline");
        let capture_directory = temp.path().join("astra-bash-outputs");
        fs::create_dir(&capture_directory).expect("capture directory");
        fs::write(capture_directory.join("capture.stdout"), "generated").expect("capture");
        let after_capture = WorkspaceFingerprint::capture(temp.path()).expect("after capture");
        assert!(before.changed_from(Some(after_capture.clone())));

        let nested = temp.path().join("user-data/astra-bash-outputs");
        fs::create_dir_all(&nested).expect("user directory");
        fs::write(nested.join("notes.txt"), "user content").expect("user content");
        let after_user = WorkspaceFingerprint::capture(temp.path()).expect("after user change");
        assert!(after_capture.changed_from(Some(after_user)));
    }

    #[test]
    fn manifest_ignores_nested_git_objects_but_observes_repo_files() {
        let temp = tempfile::tempdir().expect("tempdir");
        let nested_repo = temp.path().join("nested-repo");
        fs::create_dir(&nested_repo).expect("nested repo directory");
        assert!(
            Command::new("git")
                .args(["-C", nested_repo.to_str().unwrap(), "init", "-q"])
                .status()
                .expect("git available")
                .success()
        );
        let large_object = fs::File::create(nested_repo.join(".git/objects/large"))
            .expect("large nested Git object");
        large_object
            .set_len((MAX_STATUS_CONTENT_BYTES + 1) as u64)
            .expect("large nested Git object size");
        let user_file = nested_repo.join("notes.txt");
        fs::write(&user_file, "before").expect("initial user file");

        let before = WorkspaceFingerprint::capture(temp.path())
            .expect("nested Git internals must not exhaust manifest budget");
        fs::write(&user_file, "after").expect("updated user file");
        let after = WorkspaceFingerprint::capture(temp.path()).expect("after user change");
        assert!(before.changed_from(Some(after)));
    }

    #[test]
    fn git_fingerprint_observes_similarly_named_user_directory() {
        let temp = tempfile::tempdir().expect("tempdir");
        assert!(
            Command::new("git")
                .args(["-C", temp.path().to_str().unwrap(), "init", "-q"])
                .status()
                .expect("git available")
                .success()
        );
        let before = WorkspaceFingerprint::capture(temp.path()).expect("baseline");
        let capture_directory = temp.path().join("astra-bash-outputs");
        fs::create_dir(&capture_directory).expect("capture directory");
        fs::write(capture_directory.join("user.txt"), "user data").expect("user file");
        let after = WorkspaceFingerprint::capture(temp.path()).expect("user directory");
        assert!(before.changed_from(Some(after.clone())));
        fs::write(temp.path().join("user.txt"), "user content").expect("user file");
        let after_user = WorkspaceFingerprint::capture(temp.path()).expect("after user change");
        assert!(after.changed_from(Some(after_user)));
    }

    #[test]
    fn git_fingerprint_observes_similarly_named_directory_in_nested_workspace() {
        let temp = tempfile::tempdir().expect("tempdir");
        assert!(
            Command::new("git")
                .args(["-C", temp.path().to_str().unwrap(), "init", "-q"])
                .status()
                .expect("git available")
                .success()
        );
        let workspace = temp.path().join("nested/workspace");
        fs::create_dir_all(&workspace).expect("nested workspace");
        let before = WorkspaceFingerprint::capture(&workspace).expect("baseline");
        let capture_directory = workspace.join("astra-bash-outputs");
        fs::create_dir(&capture_directory).expect("capture directory");
        fs::write(capture_directory.join("generated.stdout"), "generated").expect("capture file");
        let after_capture = WorkspaceFingerprint::capture(&workspace).expect("after capture");
        assert!(before.changed_from(Some(after_capture.clone())));

        let user_directory = workspace.join("user/astra-bash-outputs");
        fs::create_dir_all(&user_directory).expect("user directory");
        fs::write(user_directory.join("notes.txt"), "user content").expect("user file");
        let after_user = WorkspaceFingerprint::capture(&workspace).expect("after user change");
        assert!(after_capture.changed_from(Some(after_user)));
    }

    #[tokio::test]
    async fn replaced_coordination_file_revokes_lease_integrity() {
        let temp = tempfile::tempdir().expect("tempdir");
        let lease = acquire_workspace_observation_lease_with_options(
            temp.path(),
            None,
            Duration::from_secs(1),
        )
        .await
        .expect("lease");
        let observation = lease.locks[0].path.clone();
        fs::remove_file(&observation).expect("remove locked path");
        let replacement = fs::OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&observation)
            .expect("replace locked path");
        assert!(
            !lease.integrity_valid(),
            "an unlinked/recreated lock path cannot retain receipt authority"
        );
        drop(replacement);
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[tokio::test]
    async fn transient_lock_generation_split_is_sticky_even_after_inode_restore() {
        let temp = tempfile::tempdir().expect("tempdir");
        let lease = acquire_workspace_observation_lease_with_options(
            temp.path(),
            None,
            Duration::from_secs(1),
        )
        .await
        .expect("lease");
        let lock_path = lease.locks[0].path.clone();
        let saved = lock_path.with_extension("saved-by-integrity-test");
        if saved.exists() {
            fs::remove_file(&saved).unwrap();
        }

        fs::rename(&lock_path, &saved).unwrap();
        let replacement = fs::OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&lock_path)
            .unwrap();
        drop(replacement);
        fs::remove_file(&lock_path).unwrap();
        fs::rename(&saved, &lock_path).unwrap();

        assert!(
            !lease.integrity_valid(),
            "kernel event history must catch rename/recreate/restore, not only final inode equality"
        );
        assert!(
            !lease.integrity_valid(),
            "tamper evidence must remain sticky after the event queue is drained"
        );
    }

    #[tokio::test]
    async fn typed_commit_after_generation_change_has_zero_durable_receipt() {
        let temp = tempfile::tempdir().expect("tempdir");
        let lease = acquire_workspace_mutation_lease_with_options(
            temp.path(),
            None,
            Duration::from_secs(1),
        )
        .await
        .expect("typed writer lease");
        let target = temp.path().join("answer.txt");
        fs::write(&target, "committed").expect("typed commit");

        let lock_path = lease.locks[0].path.clone();
        fs::remove_file(&lock_path).expect("invalidate coordination generation");
        let replacement = fs::OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&lock_path)
            .expect("replacement generation");

        assert_eq!(fs::read_to_string(target).unwrap(), "committed");
        assert!(!lease.integrity_valid());
        let receipt = typed_workspace_tool_receipt_for_applied(
            "write_file",
            &serde_json::json!({"path": "answer.txt", "content": "committed"}),
            temp.path(),
            false,
            lease.integrity_valid(),
        );
        assert!(
            receipt.is_none(),
            "a committed write in a revoked generation must issue zero durable receipt"
        );
        drop(replacement);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn lexical_symlink_and_target_share_lock_and_repoint_revokes_generation() {
        use std::os::unix::fs::symlink;

        let temp = tempfile::tempdir().expect("tempdir");
        let first = temp.path().join("first");
        let second = temp.path().join("second");
        let binding = temp.path().join("binding");
        fs::create_dir(&first).unwrap();
        fs::create_dir(&second).unwrap();
        symlink(&first, &binding).unwrap();

        let lease = acquire_workspace_observation_lease_with_options(
            &binding,
            None,
            Duration::from_secs(1),
        )
        .await
        .expect("symlink binding lease");
        assert!(
            acquire_workspace_observation_lease_with_options(
                &first,
                None,
                Duration::from_millis(50)
            )
            .await
            .is_err(),
            "canonical target must share a lock with its lexical symlink binding"
        );
        fs::remove_file(&binding).unwrap();
        symlink(&second, &binding).unwrap();
        assert!(
            !lease.integrity_valid(),
            "retargeting the lexical binding must revoke the admitted generation"
        );
    }

    #[tokio::test]
    async fn root_and_parent_replacement_revoke_generation() {
        let temp = tempfile::tempdir().expect("tempdir");
        let parent = temp.path().join("parent");
        let root = parent.join("workspace");
        fs::create_dir_all(&root).unwrap();
        let lease =
            acquire_workspace_observation_lease_with_options(&root, None, Duration::from_secs(1))
                .await
                .expect("binding lease");

        fs::rename(&parent, temp.path().join("old-parent")).unwrap();
        fs::create_dir_all(&root).unwrap();
        assert!(
            !lease.integrity_valid(),
            "replacing a parent/root path must revoke the admitted generation"
        );
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[tokio::test]
    async fn transient_parent_replacement_is_detected_after_original_is_restored() {
        let temp = tempfile::tempdir().expect("tempdir");
        let parent = temp.path().join("parent");
        let root = parent.join("workspace");
        let saved = temp.path().join("saved-parent");
        fs::create_dir_all(&root).unwrap();
        let lease =
            acquire_workspace_observation_lease_with_options(&root, None, Duration::from_secs(1))
                .await
                .expect("binding lease");

        fs::rename(&parent, &saved).unwrap();
        fs::create_dir_all(&root).unwrap();
        fs::remove_dir_all(&parent).unwrap();
        fs::rename(&saved, &parent).unwrap();

        assert!(
            !lease.integrity_valid(),
            "transient parent replacement cannot restore receipt authority"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn foreign_or_insecure_precreation_is_rejected() {
        use std::os::unix::fs::PermissionsExt;

        let temp = tempfile::tempdir().expect("tempdir");
        let (paths, _) =
            workspace_coordination_lock_paths(temp.path(), CoordinationLockKind::Observation)
                .expect("coordination namespace");
        for path in &paths {
            if path.exists() {
                fs::remove_file(path).unwrap();
            }
            let file = fs::OpenOptions::new()
                .create_new(true)
                .read(true)
                .write(true)
                .open(path)
                .unwrap();
            file.set_permissions(fs::Permissions::from_mode(0o666))
                .unwrap();
        }
        assert!(
            acquire_workspace_observation_lease_with_options(
                temp.path(),
                None,
                Duration::from_millis(50)
            )
            .await
            .is_err(),
            "a permissive/foreign-shaped predictable inode must be rejected, never trusted"
        );
    }

    #[cfg(unix)]
    #[test]
    fn foreign_owner_precreation_is_rejected_by_lock_shape_contract() {
        use std::os::unix::fs::PermissionsExt;

        let temp = tempfile::NamedTempFile::new_in("/tmp").unwrap();
        temp.as_file()
            .set_permissions(fs::Permissions::from_mode(0o600))
            .unwrap();
        let metadata = temp.as_file().metadata().unwrap();
        let foreign_effective_uid = unsafe { libc::geteuid() }.wrapping_add(1);

        assert!(unix_coordination_lock_metadata_is_trusted(
            &metadata,
            unsafe { libc::geteuid() }
        ));
        assert!(
            !unix_coordination_lock_metadata_is_trusted(&metadata, foreign_effective_uid),
            "the same safe-shaped inode must be rejected when it belongs to another OS user"
        );
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[tokio::test]
    async fn sequential_cross_uid_generations_share_global_mutex_not_integrity_witness() {
        let workspace = tempfile::tempdir().expect("workspace");
        let uid_a = unsafe { libc::geteuid() };
        let uid_b = uid_a.wrapping_add(1);
        let (specifications_a, _) = workspace_coordination_lock_specs_for_uid(
            workspace.path(),
            CoordinationLockKind::Observation,
            uid_a,
        )
        .expect("UID A coordination specification");
        let (specifications_b, _) = workspace_coordination_lock_specs_for_uid(
            workspace.path(),
            CoordinationLockKind::Observation,
            uid_b,
        )
        .expect("UID B coordination specification");
        assert_eq!(specifications_a.len(), specifications_b.len());

        for (specification_a, specification_b) in specifications_a.iter().zip(&specifications_b) {
            assert_eq!(
                specification_a.kernel_namespace_key, specification_b.kernel_namespace_key,
                "cross-UID mutual exclusion must remain global and kernel-owned"
            );
            assert_ne!(
                specification_a.witness_path, specification_b.witness_path,
                "one UID must never depend on another UID's persistent 0600 witness"
            );
            assert!(
                specification_a
                    .witness_path
                    .file_name()
                    .and_then(std::ffi::OsStr::to_str)
                    .is_some_and(|name| name.contains(&format!("-uid-{uid_a}.")))
            );
            assert!(
                specification_b
                    .witness_path
                    .file_name()
                    .and_then(std::ffi::OsStr::to_str)
                    .is_some_and(|name| name.contains(&format!("-uid-{uid_b}.")))
            );
        }

        let first = acquire_cross_process_lock_async(
            specifications_a[0].clone(),
            CrossProcessLockMode::Exclusive,
            None,
            Duration::from_secs(1),
        )
        .await
        .expect("UID A modeled generation");
        assert!(
            acquire_cross_process_lock_async(
                specifications_b[0].clone(),
                CrossProcessLockMode::Exclusive,
                None,
                Duration::from_millis(25)
            )
            .await
            .is_none(),
            "a different UID witness must not bypass the global kernel mutex"
        );
        drop(first);
        let second = acquire_cross_process_lock_async(
            specifications_b[0].clone(),
            CrossProcessLockMode::Exclusive,
            None,
            Duration::from_secs(1),
        )
        .await
        .expect("UID B must proceed after UID A releases the global generation");
        assert!(second.path_identity_is_unchanged());
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn coordination_host_keeps_the_root_owned_sticky_directory_requirement() {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        // Even a root-owned directory must provide sticky world-writable
        // semantics. Never modify the real host namespace for this test.
        fs::set_permissions(root.path(), fs::Permissions::from_mode(0o777)).unwrap();
        assert!(!trusted_sticky_coordination_root(
            &fs::symlink_metadata(root.path()).unwrap()
        ));
        let link = root.path().join("tmp-link");
        std::os::unix::fs::symlink(root.path(), &link).unwrap();
        assert!(!trusted_sticky_coordination_root(
            &fs::symlink_metadata(link).unwrap()
        ));
        fs::set_permissions(root.path(), fs::Permissions::from_mode(0o1777)).unwrap();
        use std::os::unix::fs::MetadataExt;
        let metadata = fs::symlink_metadata(root.path()).unwrap();
        assert_eq!(
            trusted_sticky_coordination_root(&metadata),
            metadata.uid() == 0
        );
    }

    #[tokio::test]
    async fn unsupported_coordination_host_is_not_a_missing_workspace_binding() {
        if validate_workspace_coordination_host().is_ok() {
            return;
        }
        let root = tempfile::tempdir().unwrap();
        assert_eq!(
            acquire_workspace_mutation_lease_with_options(
                root.path(),
                None,
                Duration::from_millis(20)
            )
            .await
            .err(),
            Some(WorkspaceLeaseFailure::CoordinationHostUnsupported)
        );
        assert_eq!(
            classify_workspace_lease_failure(root.path()),
            WorkspaceLeaseFailure::CoordinationHostUnsupported
        );
        assert_eq!(fs::read_dir(root.path()).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn missing_workspace_cannot_create_a_coordination_authority() {
        let temp = tempfile::tempdir().expect("tempdir");
        let missing = temp.path().join("missing");
        assert!(
            acquire_workspace_observation_lease_with_options(
                &missing,
                None,
                Duration::from_millis(20)
            )
            .await
            .is_err()
        );
        assert!(!missing.join(".astra").exists());
    }

    #[tokio::test(start_paused = true)]
    async fn capacity_wait_keeps_observed_failure_when_reacquisition_uses_remaining_deadline() {
        let capacity = WorkspaceLeaseFailure::WatcherCapacity {
            active: 64,
            requested: 23,
            limit: 64,
        };
        for final_failure in [
            WorkspaceLeaseFailure::Contended,
            WorkspaceLeaseFailure::Cancelled,
            WorkspaceLeaseFailure::BindingUnavailable,
            WorkspaceLeaseFailure::OwnershipUnsettled,
            WorkspaceLeaseFailure::WatcherUnavailable,
        ] {
            let deadline = tokio::time::Instant::now() + Duration::from_millis(10);
            let mut attempts = 0;
            let result: Result<(), WorkspaceLeaseFailure> = wait_for_workspace_lease_capacity(
                Path::new("unused-capacity-test-workspace"),
                None,
                deadline,
                || {
                    attempts += 1;
                    let first_attempt = attempts == 1;
                    async move {
                        if first_attempt {
                            return Err(capacity);
                        }
                        tokio::time::sleep_until(deadline).await;
                        Err(final_failure)
                    }
                },
            )
            .await;
            let expected = if final_failure == WorkspaceLeaseFailure::Contended {
                capacity
            } else {
                final_failure
            };
            assert_eq!(
                attempts, 2,
                "must exercise deadline exhaustion during retry"
            );
            assert_eq!(result, Err(expected));
        }

        // No capacity refusal was observed: ordinary contention stays contention.
        let result: Result<(), WorkspaceLeaseFailure> = wait_for_workspace_lease_capacity(
            Path::new("unused-capacity-test-workspace"),
            None,
            tokio::time::Instant::now(),
            || async { Err(WorkspaceLeaseFailure::Contended) },
        )
        .await;
        assert_eq!(result, Err(WorkspaceLeaseFailure::Contended));
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn macos_watch_budget_preserves_headroom_at_small_limits() {
        assert_eq!(macos_watch_descriptor_limit(32), 0);
        assert_eq!(macos_watch_descriptor_limit(64), 0);
        assert_eq!(macos_watch_descriptor_limit(80), 16);
        assert_eq!(macos_watch_descriptor_limit(256), 64);
        assert_eq!(macos_watch_descriptor_limit(4_096), 1_024);
        assert_eq!(macos_watch_descriptor_limit(16_384), 4_096);
        assert_eq!(macos_watch_descriptor_limit(usize::MAX), usize::MAX / 4);
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn macos_watch_budget_runs_with_a_low_fd_limit_in_an_isolated_process() {
        let output = Command::new(std::env::current_exe().expect("test executable"))
            .arg("workspace_observation::tests::macos_watch_budget_low_fd_helper")
            .arg("--exact")
            .arg("--nocapture")
            .env("ASTRA_TEST_MACOS_WATCH_BUDGET", "1")
            .output()
            .expect("run isolated descriptor-budget regression");
        assert!(
            output.status.success(),
            "low-FD child failed:\n{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            String::from_utf8_lossy(&output.stdout).contains("ASTRA_MACOS_WATCH_BUDGET_VERIFIED"),
            "the child must positively confirm every regression assertion ran"
        );
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn macos_watch_budget_low_fd_helper() {
        use std::sync::atomic::Ordering;

        if std::env::var_os("ASTRA_TEST_MACOS_WATCH_BUDGET").is_none() {
            return;
        }
        // Only this child changes the process limit. Parallel parent tests
        // must keep their own descriptor limits and reservations intact.
        let mut resource_limit = unsafe { std::mem::zeroed::<libc::rlimit>() };
        assert_eq!(
            unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &raw mut resource_limit) },
            0
        );
        assert!(
            resource_limit.rlim_max >= 256,
            "regression requires a hard limit of at least 256"
        );
        resource_limit.rlim_cur = 256;
        assert_eq!(
            unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &raw const resource_limit) },
            0
        );
        let soft_limit = usize::try_from(resource_limit.rlim_cur).unwrap();
        let limit = macos_watch_descriptor_limit(soft_limit);
        let fd_count = || {
            (0..soft_limit)
                .filter(|fd| unsafe { libc::fcntl(*fd as i32, libc::F_GETFD) } >= 0)
                .count()
        };
        let parent = tempfile::tempdir().expect("workspace parent");
        let roots = (0..64)
            .map(|index| {
                let root = parent.path().join(format!("workspace-{index}/a/b/c/d"));
                fs::create_dir_all(&root).expect("deep workspace");
                root
            })
            .collect::<Vec<_>>();
        let baseline = fd_count();
        let mut leases = Vec::new();
        let mut refused_root = None;
        for root in &roots {
            match acquire_workspace_observation_lease_with_options(
                root,
                None,
                Duration::from_millis(100),
            )
            .await
            {
                Ok(lease) => leases.push(lease),
                Err(WorkspaceLeaseFailure::WatcherCapacity { .. }) => {
                    refused_root = Some(root.clone())
                }
                Err(other) => panic!("unexpected admission refusal: {other}"),
            }
            assert!(MACOS_WATCH_DESCRIPTORS.load(Ordering::Acquire) <= limit);
            assert!(
                fd_count() < soft_limit.saturating_sub(32),
                "watch admission must leave descriptors for unrelated operations"
            );
        }
        assert!(
            leases.len() >= 2,
            "the low-FD budget must admit at least two independent deep workspace generations, got {}",
            leases.len()
        );
        let refused_root = refused_root.expect("64 live generations exceed the watcher budget");
        assert!(
            leases
                .iter()
                .all(WorkspaceObservationLease::integrity_valid)
        );

        // Saturating the resource budget is independent of workspace authority.
        // A direct overflow refuses before invoking the registration hook.
        let error = MacOsGenerationTamperWatch::arm_before_register(
            &leases[0].locks,
            std::iter::repeat_n(leases[0].binding_identity.path_components[0].clone(), limit),
            None,
            || panic!("capacity overflow must not register a watch"),
        )
        .err()
        .expect("oversized registration must fail closed");
        assert!(error.to_string().contains("watcher capacity exceeded"));
        let active = MACOS_WATCH_DESCRIPTORS.load(Ordering::Acquire);

        let cancelled = CancellationToken::new();
        cancelled.cancel();
        assert!(
            MacOsGenerationTamperWatch::arm(&leases[0].locks, Vec::new(), Some(&cancelled))
                .is_err()
        );
        assert_eq!(MACOS_WATCH_DESCRIPTORS.load(Ordering::Acquire), active);

        // A tampered generation stays independently revoked under saturation.
        fs::write(&leases[0].locks[0].path, "tamper").unwrap();
        assert!(!leases[0].integrity_valid());
        assert!(!leases[0].integrity_valid());
        assert!(
            leases
                .iter()
                .skip(1)
                .all(WorkspaceObservationLease::integrity_valid)
        );
        drop(leases);
        assert_eq!(MACOS_WATCH_DESCRIPTORS.load(Ordering::Acquire), 0);
        assert_eq!(
            fd_count(),
            baseline,
            "lease teardown must close all descriptors"
        );

        // Hold every successful reservation until all contenders have tried.
        // Capacity must be shared atomically across independent callers.
        let barrier = std::sync::Barrier::new(17);
        let release = std::sync::Barrier::new(17);
        let mut reserved_at_barrier = 0;
        std::thread::scope(|scope| {
            for _ in 0..16 {
                let barrier = &barrier;
                let release = &release;
                scope.spawn(move || {
                    let reservation = MacOsWatchDescriptorReservation::reserve(limit / 8).ok();
                    barrier.wait();
                    release.wait();
                    drop(reservation);
                });
            }
            barrier.wait();
            reserved_at_barrier = MACOS_WATCH_DESCRIPTORS.load(Ordering::Acquire);
            release.wait();
        });
        assert_eq!(reserved_at_barrier, limit);
        assert_eq!(MACOS_WATCH_DESCRIPTORS.load(Ordering::Acquire), 0);

        let fresh = acquire_workspace_observation_lease_with_options(
            &refused_root,
            None,
            Duration::from_secs(1),
        )
        .await
        .expect("refused workspace can reacquire after capacity is released");
        assert!(fresh.integrity_valid());
        let mut missing = WorkspacePathIdentity::capture(refused_root.clone()).unwrap();
        missing.path = refused_root.join("missing-binding");
        let before_failure = MACOS_WATCH_DESCRIPTORS.load(Ordering::Acquire);
        assert!(MacOsGenerationTamperWatch::arm(&fresh.locks, [missing], None).is_err());
        assert_eq!(
            MACOS_WATCH_DESCRIPTORS.load(Ordering::Acquire),
            before_failure
        );
        let cancel_during_registration = CancellationToken::new();
        let error = MacOsGenerationTamperWatch::arm_before_register(
            &fresh.locks,
            Vec::new(),
            Some(&cancel_during_registration),
            || cancel_during_registration.cancel(),
        )
        .err()
        .expect("registration cancellation must fail closed");
        assert_eq!(error.kind(), std::io::ErrorKind::Interrupted);
        assert_eq!(
            MACOS_WATCH_DESCRIPTORS.load(Ordering::Acquire),
            before_failure
        );
        drop(fresh);
        assert_eq!(MACOS_WATCH_DESCRIPTORS.load(Ordering::Acquire), 0);
        assert_eq!(
            fd_count(),
            baseline,
            "failed admission must not leak descriptors"
        );

        // A transient process-wide shortage consumes the caller's wait and
        // retains the observed capacity facts at the tool boundary.
        let occupied = MacOsWatchDescriptorReservation::reserve(limit).unwrap();
        let started = tokio::time::Instant::now();
        let failure = acquire_workspace_observation_lease_with_options(
            &refused_root,
            None,
            Duration::from_millis(50),
        )
        .await
        .err()
        .expect("full budget must reject after waiting");
        assert!(tokio::time::Instant::now() - started >= Duration::from_millis(50));
        assert!(
            matches!(failure, WorkspaceLeaseFailure::WatcherCapacity { active, requested, limit: actual_limit }
            if active == limit && requested <= limit && actual_limit == limit)
        );
        let result = crate::workspace_lease_failure_tool_result("bash", failure);
        assert_eq!(
            result.metadata.as_ref().unwrap()["reason"],
            "watcher_capacity"
        );
        assert_eq!(
            result.metadata.as_ref().unwrap()["watcher_descriptors"]["active"],
            limit
        );
        assert_eq!(
            result.metadata.as_ref().unwrap()["next_action"],
            "wait_for_process_watcher_capacity"
        );

        let cancel = CancellationToken::new();
        let cancelled_wait = acquire_workspace_observation_lease_with_options(
            &refused_root,
            Some(&cancel),
            Duration::from_secs(1),
        );
        tokio::pin!(cancelled_wait);
        tokio::select! {
            _ = &mut cancelled_wait => panic!("capacity shortage must wait within the caller budget"),
            _ = tokio::time::sleep(Duration::from_millis(20)) => {},
        }
        cancel.cancel();
        assert!(matches!(
            cancelled_wait.await,
            Err(WorkspaceLeaseFailure::Cancelled)
        ));
        assert_eq!(MACOS_WATCH_DESCRIPTORS.load(Ordering::Acquire), limit);

        let waiting = acquire_workspace_mutation_lease_with_options(
            &refused_root,
            None,
            Duration::from_secs(1),
        );
        tokio::pin!(waiting);
        tokio::select! {
            _ = &mut waiting => panic!("another workspace's budget must cause a bounded wait"),
            _ = tokio::time::sleep(Duration::from_millis(20)) => {},
        }
        drop(occupied);
        let admitted = waiting
            .await
            .expect("capacity release must admit the waiting writer");
        assert!(admitted.integrity_valid());
        drop(admitted);
        assert_eq!(MACOS_WATCH_DESCRIPTORS.load(Ordering::Acquire), 0);
        assert_eq!(fd_count(), baseline);

        // A limit that cannot fit any watcher is a repairable configuration
        // failure, never advice to retry the same workspace forever.
        resource_limit.rlim_cur = 64;
        assert_eq!(
            unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &raw const resource_limit) },
            0
        );
        let failure = tokio::time::timeout(
            Duration::from_millis(100),
            acquire_workspace_observation_lease_with_options(
                &refused_root,
                None,
                Duration::from_secs(1),
            ),
        )
        .await
        .expect("a zero budget must not consume a transient wait")
        .err()
        .expect("zero budget refuses admission");
        assert!(matches!(
            failure,
            WorkspaceLeaseFailure::WatcherCapacity { limit: 0, .. }
        ));
        let result = crate::workspace_lease_failure_tool_result("bash", failure);
        assert_eq!(result.metadata.as_ref().unwrap()["retryable"], false);
        assert_eq!(
            result.metadata.as_ref().unwrap()["next_action"],
            "repair_process_watcher_capacity"
        );
        assert_eq!(MACOS_WATCH_DESCRIPTORS.load(Ordering::Acquire), 0);
        println!("ASTRA_MACOS_WATCH_BUDGET_VERIFIED");
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn macos_coordination_supports_independent_workspace_generations() {
        let root = stable_coordination_root().expect("trusted macOS coordination root");
        assert_eq!(root, Path::new("/private/tmp"));

        let first_workspace = tempfile::tempdir().expect("first workspace");
        let second_workspace = tempfile::tempdir().expect("second workspace");
        let first = acquire_workspace_observation_lease_with_options(
            first_workspace.path(),
            None,
            Duration::from_secs(1),
        )
        .await
        .expect("first workspace generation");
        let second = acquire_workspace_observation_lease_with_options(
            second_workspace.path(),
            None,
            Duration::from_secs(1),
        )
        .await
        .expect("independent workspace generation");
        assert!(first.integrity_valid());
        assert!(second.integrity_valid());
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn macos_witness_watch_retains_admitted_inode_across_path_substitution() {
        let workspace = tempfile::tempdir().unwrap();
        let lease = acquire_workspace_observation_lease_with_options(
            workspace.path(),
            None,
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        let witness = &lease.locks[0].path;
        let aside = witness.with_extension("review-original");
        let substitute = witness.with_extension("review-substitute");
        fs::rename(witness, &aside).unwrap();
        fs::write(witness, "").unwrap();
        let watch =
            MacOsGenerationTamperWatch::arm_before_register(&lease.locks, Vec::new(), None, || {
                fs::rename(witness, &substitute).unwrap();
                fs::rename(&aside, witness).unwrap();
            })
            .unwrap();
        assert!(watch.is_untampered(), "restoration preceded registration");
        fs::write(witness, "tamper").unwrap();
        fs::write(witness, "").unwrap();
        assert!(!watch.is_untampered(), "must observe A, not substituted B");
        assert!(!watch.is_untampered());
        fs::remove_file(substitute).unwrap();
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn macos_binding_descriptor_rejects_substitution_after_path_restore() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("binding");
        let aside = temp.path().join("original");
        let substitute = temp.path().join("substitute");
        fs::create_dir(&path).unwrap();
        let identity = WorkspacePathIdentity::capture(path.clone()).unwrap();
        fs::rename(&path, &aside).unwrap();
        fs::create_dir(&path).unwrap();
        let result = MacOsGenerationTamperWatch::open_binding_descriptor(&identity, || {
            fs::rename(&path, &substitute).unwrap();
            fs::rename(&aside, &path).unwrap();
        });
        assert!(identity.is_unchanged());
        assert!(result.is_err());
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn macos_concurrent_validators_keep_event_revocation_sticky() {
        let workspace = tempfile::tempdir().unwrap();
        let lease = acquire_workspace_observation_lease_with_options(
            workspace.path(),
            None,
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        let watch = &lease.tamper_watch.watcher;
        let witness = &lease.locks[0].path;
        fs::write(witness, "tamper").unwrap();
        fs::write(witness, "").unwrap();
        let barrier = std::sync::Barrier::new(2);
        let barrier = &barrier;
        let (drained, wait_drained) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let first = scope.spawn(|| {
                let result = watch.is_untampered_before_poll(|| {
                    barrier.wait();
                });
                drained.send(()).unwrap();
                result
            });
            let second = scope.spawn(move || {
                watch.is_untampered_before_poll(|| {
                    barrier.wait();
                    wait_drained.recv().unwrap();
                })
            });
            assert!(!first.join().unwrap());
            assert!(!second.join().unwrap());
        });
        assert!(!lease.integrity_valid());
        assert!(!lease.integrity_valid());
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn macos_parent_directory_flock_does_not_block_workspace_admission() {
        let workspace = tempfile::tempdir().expect("workspace");
        let marker = workspace.path().join("parent-flock-ready");
        let mut child = Command::new(std::env::current_exe().expect("current test executable"))
            .arg("workspace_observation::tests::cross_process_workspace_observation_lease_helper")
            .arg("--exact")
            .arg("--nocapture")
            .env(CROSS_PROCESS_LEASE_HELPER_ENV, workspace.path())
            .env(CROSS_PROCESS_LEASE_MARKER_ENV, &marker)
            .env(CROSS_PROCESS_LEASE_MODE_ENV, "macos-parent-flock-holder")
            .spawn()
            .expect("spawn external parent-flock holder");
        let deadline = Instant::now() + Duration::from_secs(5);
        while !marker.exists() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(marker.exists(), "parent-flock holder did not become ready");

        let lease = acquire_workspace_observation_lease_with_options(
            workspace.path(),
            None,
            Duration::from_secs(1),
        )
        .await;
        child.kill().expect("stop parent-flock holder");
        let _ = child.wait().expect("reap parent-flock holder");
        assert!(
            lease.is_ok(),
            "an unrelated flock on /private must not block every workspace namespace"
        );
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn macos_raw_record_lock_is_workspace_scoped_and_released_on_crash() {
        let workspace = tempfile::tempdir().expect("contended workspace");
        let independent = tempfile::tempdir().expect("independent workspace");
        let marker = workspace.path().join("raw-record-lock-ready");
        let mut child = Command::new(std::env::current_exe().expect("current test executable"))
            .arg("workspace_observation::tests::cross_process_workspace_observation_lease_helper")
            .arg("--exact")
            .arg("--nocapture")
            .env(CROSS_PROCESS_LEASE_HELPER_ENV, workspace.path())
            .env(CROSS_PROCESS_LEASE_MARKER_ENV, &marker)
            .env(CROSS_PROCESS_LEASE_MODE_ENV, "macos-raw-record-lock-holder")
            .spawn()
            .expect("spawn raw record-lock holder");
        let deadline = Instant::now() + Duration::from_secs(5);
        while !marker.exists() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(
            marker.exists(),
            "raw record-lock holder did not become ready"
        );

        assert!(
            acquire_workspace_observation_lease_with_options(
                workspace.path(),
                None,
                Duration::from_millis(50)
            )
            .await
            .is_err(),
            "an externally held namespace byte must reject a second generation"
        );
        let independent_lease = acquire_workspace_observation_lease_with_options(
            independent.path(),
            None,
            Duration::from_secs(1),
        )
        .await;
        child.kill().expect("crash raw record-lock holder");
        let _ = child.wait().expect("reap raw record-lock holder");
        assert!(
            independent_lease.is_ok(),
            "a record lock must contend only its derived workspace byte"
        );
        assert!(
            acquire_workspace_observation_lease_with_options(
                workspace.path(),
                None,
                Duration::from_secs(1)
            )
            .await
            .is_ok(),
            "the raw record lock must disappear when its holder crashes"
        );
    }

    #[tokio::test]
    async fn admitted_added_directory_is_bound_and_uncertainty_covers_it() {
        if validate_workspace_coordination_host().is_err() {
            return;
        }
        let repository = tempfile::tempdir().unwrap();
        let added = tempfile::tempdir().unwrap();
        let lease = acquire_workspace_mutation_lease_with_paths(
            repository.path(),
            &[added.path().to_path_buf()],
            None,
            Duration::from_secs(1),
        )
        .await
        .unwrap();
        lease.mark_unsettled();
        assert_eq!(
            workspace_ownership_is_unsettled(repository.path()),
            Some(true)
        );
        assert_eq!(workspace_ownership_is_unsettled(added.path()), Some(true));
        drop(lease);
        confirm_workspace_stopped(repository.path()).await.unwrap();
        confirm_workspace_stopped(added.path()).await.unwrap();
    }

    #[tokio::test]
    async fn unsettled_additional_root_refuses_admission_until_recovered() {
        let primary = tempfile::tempdir().unwrap();
        let extra = tempfile::tempdir().unwrap();
        assert!(mark_workspace_observation_unsettled(extra.path()));
        let roots = [extra.path().to_path_buf()];
        assert!(matches!(
            acquire_workspace_mutation_lease_with_paths(
                primary.path(),
                &roots,
                None,
                Duration::from_secs(1),
            )
            .await,
            Err(WorkspaceLeaseFailure::OwnershipUnsettled)
        ));
        confirm_workspace_stopped(extra.path()).await.unwrap();
        assert!(
            acquire_workspace_mutation_lease_with_paths(
                primary.path(),
                &roots,
                None,
                Duration::from_secs(1),
            )
            .await
            .is_ok()
        );
    }

    #[tokio::test]
    async fn dropping_writer_propagates_unsettled_owner_to_additional_roots() {
        let primary = tempfile::tempdir().unwrap();
        let extra = tempfile::tempdir().unwrap();
        let roots = [extra.path().to_path_buf()];
        let lease = acquire_workspace_mutation_lease_with_paths(
            primary.path(),
            &roots,
            None,
            Duration::from_secs(1),
        )
        .await
        .unwrap();
        let writer = begin_workspace_writer_after_lease(primary.path(), lease).unwrap();
        assert!(mark_workspace_observation_unsettled(primary.path()));
        drop(writer);

        assert!(matches!(
            acquire_workspace_mutation_lease_with_options(
                extra.path(),
                None,
                Duration::from_millis(100),
            )
            .await,
            Err(WorkspaceLeaseFailure::OwnershipUnsettled)
        ));
        confirm_workspace_stopped(primary.path()).await.unwrap();
        confirm_workspace_stopped(extra.path()).await.unwrap();
    }

    #[tokio::test]
    async fn changed_or_missing_added_directory_is_not_admitted() {
        if validate_workspace_coordination_host().is_err() {
            return;
        }
        let repository = tempfile::tempdir().unwrap();
        let base = tempfile::tempdir().unwrap();
        let added = base.path().join("added");
        assert!(matches!(
            acquire_workspace_mutation_lease_with_paths(
                repository.path(),
                std::slice::from_ref(&added),
                None,
                Duration::from_secs(1),
            )
            .await,
            Err(WorkspaceLeaseFailure::BindingUnavailable)
        ));
        fs::create_dir(&added).unwrap();
        let lease = acquire_workspace_mutation_lease_with_paths(
            repository.path(),
            std::slice::from_ref(&added),
            None,
            Duration::from_secs(1),
        )
        .await
        .unwrap();
        fs::rename(&added, base.path().join("original")).unwrap();
        fs::create_dir(&added).unwrap();
        assert!(!lease.coordination_integrity_valid());
    }

    #[tokio::test]
    async fn independent_workspaces_can_share_an_added_directory() {
        if validate_workspace_coordination_host().is_err() {
            return;
        }
        let first = tempfile::tempdir().unwrap();
        let second = tempfile::tempdir().unwrap();
        let shared = tempfile::tempdir().unwrap();
        let paths = [shared.path().to_path_buf()];
        let first_lease = acquire_workspace_mutation_lease_with_paths(
            first.path(),
            &paths,
            None,
            Duration::from_secs(1),
        )
        .await
        .unwrap();
        let second_lease = acquire_workspace_mutation_lease_with_paths(
            second.path(),
            &paths,
            None,
            Duration::from_millis(250),
        )
        .await
        .expect("a shared added directory must not serialize unrelated workspaces");
        drop(first_lease);
        drop(second_lease);
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn macos_simultaneous_contenders_never_overlap_and_make_progress() {
        let temp = tempfile::tempdir().expect("test root");
        let workspace = temp.path().join("workspace");
        let control = temp.path().join("control");
        fs::create_dir(&workspace).expect("workspace");
        fs::create_dir(&control).expect("control directory");
        let first_marker = control.join("first-ready");
        let second_marker = control.join("second-ready");
        let spawn_contender = |marker: &Path| {
            Command::new(std::env::current_exe().expect("current test executable"))
                .arg(
                    "workspace_observation::tests::cross_process_workspace_observation_lease_helper",
                )
                .arg("--exact")
                .arg("--nocapture")
                .env(CROSS_PROCESS_LEASE_HELPER_ENV, &workspace)
                .env(CROSS_PROCESS_LEASE_MARKER_ENV, marker)
                .env(
                    CROSS_PROCESS_LEASE_MODE_ENV,
                    "macos-simultaneous-contender",
                )
                .spawn()
                .expect("spawn simultaneous contender")
        };
        let mut first = spawn_contender(&first_marker);
        let mut second = spawn_contender(&second_marker);
        let deadline = Instant::now() + Duration::from_secs(5);
        while (!first_marker.exists() || !second_marker.exists()) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(
            first_marker.exists() && second_marker.exists(),
            "both contenders must reach the start barrier"
        );
        fs::write(control.join("start"), "go").expect("release contenders");

        let first_status = first.wait().expect("wait for first contender");
        let second_status = second.wait().expect("wait for second contender");
        assert!(
            first_status.success(),
            "first contender failed: {first_status}"
        );
        assert!(
            second_status.success(),
            "second contender failed: {second_status}"
        );
        assert!(
            !control.join("overlap").exists(),
            "two workspace generations obtained authority simultaneously"
        );
    }

    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    #[tokio::test]
    async fn platform_without_stable_tamper_watch_refuses_receipt_authority() {
        let temp = tempfile::tempdir().expect("tempdir");
        assert!(stable_coordination_root().is_none());
        assert!(
            acquire_workspace_observation_lease_with_options(
                temp.path(),
                None,
                Duration::from_millis(20)
            )
            .await
            .is_err(),
            "unsupported platforms must reject execution instead of claiming cross-user authority"
        );
    }

    #[test]
    fn fallback_ignores_mtime_but_detects_same_size_rewrite_and_mode_change() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("value");
        fs::write(&path, b"abcd").unwrap();
        let before = manifest_snapshot(temp.path());
        fs::write(&path, b"wxyz").unwrap();
        let after_content = manifest_snapshot(temp.path());
        assert!(before.changed_from(Some(after_content)));

        fs::write(&path, b"abcd").unwrap();
        let restored = manifest_snapshot(temp.path());
        assert!(!before.changed_from(Some(restored)));

        // A metadata-only timestamp change is not a deliverable mutation.
        let touch = Command::new("touch").arg(&path).status().unwrap();
        assert!(touch.success());
        let touched = manifest_snapshot(temp.path());
        assert!(!before.changed_from(Some(touched)));

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut permissions = fs::metadata(&path).unwrap().permissions();
            permissions.set_mode(0o600);
            fs::set_permissions(&path, permissions).unwrap();
            let mode_changed = manifest_snapshot(temp.path());
            assert!(before.changed_from(Some(mode_changed)));
        }
    }

    #[test]
    fn git_fingerprint_is_bound_to_subdirectory_and_observes_direct_ignored_files() {
        let temp = tempfile::tempdir().expect("tempdir");
        let run = |args: &[&str]| {
            let status = Command::new("git")
                .args(["-C", temp.path().to_str().unwrap()])
                .args(args)
                .status()
                .expect("git available");
            assert!(status.success(), "git command failed: {args:?}");
        };
        run(&["init", "-q"]);
        run(&["config", "user.email", "astra@example.invalid"]);
        run(&["config", "user.name", "Astra Test"]);
        fs::create_dir_all(temp.path().join("app")).unwrap();
        fs::create_dir_all(temp.path().join("sibling")).unwrap();
        fs::write(temp.path().join("app/tracked"), "base").unwrap();
        fs::write(temp.path().join("sibling/outside"), "base").unwrap();
        fs::write(temp.path().join(".gitignore"), "app/ignored.txt\n").unwrap();
        run(&["add", "."]);
        run(&["commit", "-qm", "initial"]);
        fs::write(temp.path().join("app/ignored.txt"), "one").unwrap();

        let app = temp.path().join("app");
        let before = WorkspaceFingerprint::capture(&app).expect("git fingerprint");
        fs::write(temp.path().join("sibling/outside"), "changed").unwrap();
        let sibling_only = WorkspaceFingerprint::capture(&app).expect("git fingerprint");
        assert!(!before.changed_from(Some(sibling_only)));

        fs::write(temp.path().join("app/ignored.txt"), "two").unwrap();
        let ignored_changed = WorkspaceFingerprint::capture(&app).expect("git fingerprint");
        assert!(before.changed_from(Some(ignored_changed)));
    }

    #[test]
    fn parent_ignored_ancestor_falls_back_to_bound_manifest() {
        let temp = tempfile::tempdir().expect("tempdir");
        let run = |args: &[&str]| {
            assert!(
                Command::new("git")
                    .args(["-C", temp.path().to_str().unwrap()])
                    .args(args)
                    .status()
                    .expect("git available")
                    .success()
            );
        };
        run(&["init", "-q"]);
        fs::write(temp.path().join(".gitignore"), "target/\n").unwrap();
        let workspace = temp.path().join("target/task-tmp/case");
        fs::create_dir_all(&workspace).unwrap();
        fs::write(workspace.join("result.txt"), "one").unwrap();

        let before = WorkspaceFingerprint::capture(&workspace).expect("bounded fallback");
        fs::write(workspace.join("result.txt"), "two").unwrap();
        let after = WorkspaceFingerprint::capture(&workspace).expect("bounded fallback");
        assert!(before.changed_from(Some(after)));
    }

    #[test]
    fn ignored_directory_is_bounded_without_walking_an_unbounded_tree() {
        let temp = tempfile::tempdir().expect("tempdir");
        let run = |args: &[&str]| {
            let status = Command::new("git")
                .args(["-C", temp.path().to_str().unwrap()])
                .args(args)
                .status()
                .expect("git available");
            assert!(status.success());
        };
        run(&["init", "-q"]);
        run(&["config", "user.email", "astra@example.invalid"]);
        run(&["config", "user.name", "Astra Test"]);
        fs::write(temp.path().join(".gitignore"), "build/\n").unwrap();
        fs::write(temp.path().join("tracked"), "base").unwrap();
        run(&["add", "."]);
        run(&["commit", "-qm", "initial"]);
        fs::create_dir(temp.path().join("build")).unwrap();
        for index in 0..100 {
            fs::write(temp.path().join(format!("build/file-{index}")), "x").unwrap();
        }
        let before = WorkspaceFingerprint::capture(temp.path()).expect("bounded git fingerprint");
        fs::write(temp.path().join("build/file-1"), "changed").unwrap();
        let after = WorkspaceFingerprint::capture(temp.path()).expect("bounded git fingerprint");
        assert!(before.changed_from(Some(after)));

        // A cache-sized ignored tree is not silently treated as unchanged;
        // the bounded observer fails closed once its evidence budget is
        // exceeded.
        fs::create_dir(temp.path().join("build/large")).unwrap();
        for index in 0..(MAX_IGNORED_ENTRIES + 1) {
            fs::write(temp.path().join(format!("build/large/file-{index}")), "x").unwrap();
        }
        assert!(WorkspaceFingerprint::capture(temp.path()).is_none());
    }

    #[cfg(unix)]
    #[test]
    fn ignored_directory_symlink_does_not_escape_bound_workspace() {
        let temp = tempfile::tempdir().expect("tempdir");
        let external = tempfile::tempdir().expect("external tempdir");
        let run = |args: &[&str]| {
            let status = Command::new("git")
                .args(["-C", temp.path().to_str().unwrap()])
                .args(args)
                .status()
                .expect("git available");
            assert!(status.success(), "git command failed: {args:?}");
        };
        run(&["init", "-q"]);
        run(&["config", "user.email", "astra@example.invalid"]);
        run(&["config", "user.name", "Astra Test"]);
        fs::write(temp.path().join(".gitignore"), "ignored/\n").unwrap();
        fs::write(temp.path().join("tracked"), "base").unwrap();
        run(&["add", "."]);
        run(&["commit", "-qm", "initial"]);
        fs::write(external.path().join("payload"), "one").unwrap();
        std::os::unix::fs::symlink(external.path(), temp.path().join("ignored")).unwrap();

        let before = WorkspaceFingerprint::capture(temp.path()).expect("fingerprint");
        fs::write(external.path().join("payload"), "two").unwrap();
        let after = WorkspaceFingerprint::capture(temp.path()).expect("fingerprint");
        assert!(
            !before.changed_from(Some(after)),
            "external symlink target must not affect bound workspace receipt"
        );
    }
}
