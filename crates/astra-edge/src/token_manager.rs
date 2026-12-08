//! Single owner of the edge token state machine.
//!
//! Four things used to race each other across scattered CAS patches and
//! guards: the in-memory token, the persisted token file, the one-shot
//! startup fallback candidate, and in-flight renewal responses. Review rounds
//! 8–11 each found another interleaving. This module ends that class of bug
//! structurally: **every transition happens under ONE async mutex**, so the
//! invariants below hold by construction instead of by per-call-site
//! vigilance.
//!
//! Invariants (all enforced inside the lock):
//!   1. `current` only changes via: startup selection, a renewal whose
//!      request snapshot still equals `current` (stale responses are
//!      discarded), or a one-shot fallback swap after a permanent auth
//!      failure.
//!   2. The token FILE never regresses **within this process**: renewal and
//!      retry writes carry `current`; heal-writes (AuthOk) carry the proven
//!      connection snapshot, gated by the generation rule
//!      ([`should_persist_proven`]) so a stale snapshot can never overwrite a
//!      strictly newer persisted token.
//!   3. A failed file write marks the state dirty; the dirty flag can never
//!      be lost to a concurrent transition because clearing it happens in the
//!      same critical section that re-reads `current` and writes the file.
//!   4. Non-MOI explicit credentials never mix with the MOI token file
//!      (enforced at startup selection in `resolve_config` and by the
//!      generation rule).
//!
//! Known limitation (documented, accepted): the guarantees are
//! **single-process**. Two processes sharing a workspace (rolling restart
//! overlap) cannot regress each other's atomic writes ([`write_token_atomic`]
//! uses unique temp names + rename), but the read-check-write in
//! [`TokenManager::mark_proven`] is not cross-process atomic, so a
//! transiently stale write can win the rename race; the next successful
//! authentication heals it. A cross-process flock is the upgrade path if
//! overlapping runs become a supported topology.
//!
//! File IO runs synchronously inside the async mutex — a deliberate tradeoff:
//! writes are tiny and rare, the critical section has no nested locks and no
//! external awaits (verified: no deadlock), and it is exactly what makes the
//! read-check-write sequences atomic in-process. Revisit with spawn_blocking
//! only if slow volumes show up in practice.

use std::path::PathBuf;
use std::sync::Arc;

use astra_server_types::edge_ws_protocol::ManagedEdgeRegistration;

use crate::token_renewal::{
    parse_moi_token_claims, read_valid_file_token, same_moi_identity, should_persist_proven,
    token_file_needs_permission_repair, write_token_atomic,
};

/// Result of applying a renewal response.
#[derive(Debug, PartialEq, Eq)]
pub enum RenewApply {
    /// Installed as the current token and persisted.
    Applied,
    /// Installed as the current token, but the file write failed — the state
    /// is dirty and the caller should schedule fast persistence retries.
    AppliedUnpersisted,
    /// The shared token changed while the renewal was in flight (fallback
    /// swap or another writer). The response was discarded; renew again from
    /// the new current token.
    Discarded,
}

struct TokenState {
    current: String,
    /// One-shot alternate startup credential (same identity domain). Consumed
    /// by the first permanent auth failure.
    fallback: Option<String>,
    /// The token file is behind `current` (a write failed). Persistence
    /// retries clear this in the same critical section that writes the file.
    dirty: bool,
    /// The credential that most recently authenticated in this process.
    proven: Option<String>,
}

/// Single owner of the edge token: memory value, token file, fallback
/// candidate and persistence debt all live behind one lock.
pub struct TokenManager {
    state: tokio::sync::Mutex<TokenState>,
    token_file: PathBuf,
    /// Wakes the persistence-retry consumer when the state becomes dirty.
    persist_notify: tokio::sync::Notify,
    renewals: tokio::sync::watch::Sender<Option<ManagedEdgeRegistration>>,
}

impl std::fmt::Debug for TokenManager {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TokenManager")
            .field("token_file", &self.token_file)
            .finish()
    }
}

impl TokenManager {
    pub fn new(initial: String, fallback: Option<String>, token_file: PathBuf) -> Arc<Self> {
        Arc::new(Self {
            state: tokio::sync::Mutex::new(TokenState {
                current: initial,
                fallback,
                dirty: false,
                proven: None,
            }),
            token_file,
            persist_notify: tokio::sync::Notify::new(),
            renewals: tokio::sync::watch::channel(None).0,
        })
    }

    /// The token to use for a new connection attempt / renewal request.
    pub async fn snapshot(&self) -> String {
        self.state.lock().await.current.clone()
    }

    pub fn subscribe_renewals(
        &self,
    ) -> tokio::sync::watch::Receiver<Option<ManagedEdgeRegistration>> {
        self.renewals.subscribe()
    }

    /// A connection authenticated successfully with `proven`. Heal the token
    /// file when the generation rule allows it (never regress past a strictly
    /// newer persisted token; ties go to the proven token; non-MOI tokens
    /// never touch the file). When the file already contains exactly `proven`,
    /// rewrite it if needed to enforce private credential-file permissions.
    ///
    /// A renewal can install that newer token while this connection is still
    /// authenticating. Proving the pre-renewal snapshot must not rewind the
    /// in-memory fallback behind the token the process is using now. Equal
    /// `(iat, exp)` is not a newer generation: renewal may issue that sibling
    /// in the same second, so the timestamp tie cannot order the two tokens.
    pub async fn mark_proven(&self, proven: &str) {
        let mut state = self.state.lock().await;
        let renewed_current = state.proven.as_deref() == Some(state.current.as_str())
            && proven != state.current
            && Self::snapshot_is_not_newer_than_current(proven, &state.current);
        if renewed_current {
            // The snapshot is not newer than the credential renewal installed.
            // Leave both the in-memory fallback and the token file alone.
            return;
        }
        state.proven = Some(proven.to_string());
        // Expired file tokens are treated as absent: a dead token must not win
        // the generation comparison against a token that just proved itself.
        let now_unix = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0);
        let existing = read_valid_file_token(&self.token_file, now_unix);
        let repair_permissions = existing.as_deref() == Some(proven)
            && token_file_needs_permission_repair(&self.token_file);
        if !repair_permissions && !should_persist_proven(existing.as_deref(), proven) {
            return;
        }
        match write_token_atomic(&self.token_file, proven) {
            Ok(()) => {
                // The file now holds `proven`; when that IS the current token,
                // any outstanding debt has just been settled by this write.
                if state.current == proven {
                    state.dirty = false;
                }
            }
            Err(error) => {
                tracing::warn!(
                    target: "astra.edge",
                    path = %self.token_file.display(),
                    error = %error,
                    "failed to persist proven-good edge token — persistence retry scheduled"
                );
                // Only mark dirty when the proven token IS the current one:
                // retries always write `current`, and overwriting the file
                // with a stale proven snapshot via the retry path would
                // regress it.
                if state.current == proven {
                    state.dirty = true;
                    self.persist_notify.notify_one();
                }
            }
        }
    }

    /// Apply a renewal response that was requested with `requested_with`.
    /// Discarded (without side effects) when the current token changed while
    /// the request was in flight — the concurrent switch wins.
    pub async fn apply_renewed(&self, requested_with: &str, new_token: String) -> RenewApply {
        let mut state = self.state.lock().await;
        if state.current != requested_with {
            return RenewApply::Discarded;
        }
        // The renewal endpoint accepted the token this process presented and
        // issued its replacement. That replacement is the credential to fall
        // back to, including when the connection that presented the old token
        // has not observed AuthOk yet.
        state.proven = Some(new_token.clone());
        state.current = new_token;
        let _ = self
            .renewals
            .send(Some(ManagedEdgeRegistration::new(state.current.clone())));
        if let Err(error) = write_token_atomic(&self.token_file, &state.current) {
            tracing::warn!(
                target: "astra.edge",
                path = %self.token_file.display(),
                error = %error,
                "failed to persist renewed edge token — persistence retry scheduled"
            );
            state.dirty = true;
            self.persist_notify.notify_one();
            return RenewApply::AppliedUnpersisted;
        }
        state.dirty = false;
        RenewApply::Applied
    }

    /// Same identity and not a strictly newer `(iat, exp)`. A different
    /// identity, or a token this helper cannot parse, keeps the existing file
    /// rule in `should_persist_proven`.
    fn snapshot_is_not_newer_than_current(snapshot: &str, current: &str) -> bool {
        let (Some(snapshot), Some(current)) = (
            parse_moi_token_claims(snapshot),
            parse_moi_token_claims(current),
        ) else {
            return false;
        };
        same_moi_identity(&snapshot, &current)
            && (snapshot.iat, snapshot.exp) <= (current.iat, current.exp)
    }

    /// Try `candidate` on the next connection without writing it to the token
    /// file. The one-shot fallback is the credential that last authenticated,
    /// even when `candidate` supersedes another candidate that has not, so
    /// any number of rejected handoffs still end on a working credential.
    /// Before anything has authenticated, the existing fallback is kept, or
    /// the current credential becomes it.
    /// Returns whether the next connection uses a different credential.
    pub async fn stage_unproven_candidate(&self, candidate: String) -> bool {
        if candidate.is_empty() {
            return false;
        }
        let mut state = self.state.lock().await;
        if state.current == candidate {
            return false;
        }
        if state.dirty {
            // Retrying later would persist the unproven candidate, so the debt
            // ends here. If this write fails, whichever credential next
            // authenticates heals the file through `mark_proven`.
            if let Err(error) = write_token_atomic(&self.token_file, &state.current) {
                tracing::warn!(
                    target: "astra.edge",
                    path = %self.token_file.display(),
                    error = %error,
                    "cannot persist the working edge token before staging a handed-off credential"
                );
            }
            state.dirty = false;
        }
        let previous = std::mem::replace(&mut state.current, candidate);
        if let Some(proven) = state
            .proven
            .clone()
            .filter(|proven| *proven != state.current)
        {
            state.fallback = Some(proven);
        } else if state.fallback.is_none() {
            state.fallback = Some(previous);
        }
        true
    }

    /// Swap to the one-shot fallback credential after a permanent auth
    /// failure. Returns false when no fallback is available (caller gives up).
    /// The fallback is not persisted here: it must prove itself first
    /// (`mark_proven` on its first successful authentication).
    pub async fn swap_to_fallback(&self) -> bool {
        let mut state = self.state.lock().await;
        match state.fallback.take() {
            Some(fallback) => {
                state.current = fallback;
                // The file intentionally keeps the previous credential until
                // the fallback proves itself. Dropping any outstanding debt is
                // deliberate: retrying would persist the UNPROVEN fallback,
                // and the failed previous current is not worth writing either.
                state.dirty = false;
                // Wake the renewal loop: the fallback is by definition the
                // older startup candidate and may be close to expiry — it
                // must not wait out the 6h check interval (M2, round 12).
                self.persist_notify.notify_one();
                true
            }
            None => false,
        }
    }

    /// Attempt to clear persistence debt: re-reads `current` and writes it in
    /// the SAME critical section, so a token switched in after a previous
    /// failed write can never be skipped. Returns true when the state is
    /// clean afterwards.
    pub async fn retry_persist(&self) -> bool {
        let mut state = self.state.lock().await;
        if !state.dirty {
            return true;
        }
        match write_token_atomic(&self.token_file, &state.current) {
            Ok(()) => {
                state.dirty = false;
                tracing::info!(
                    target: "astra.edge",
                    path = %self.token_file.display(),
                    "edge token persistence recovered"
                );
                true
            }
            Err(error) => {
                tracing::warn!(
                    target: "astra.edge",
                    path = %self.token_file.display(),
                    error = %error,
                    "retry of edge token persistence failed"
                );
                false
            }
        }
    }

    /// Await a persistence-debt wakeup (used by the retry consumers).
    pub async fn persist_debt_notified(&self) {
        self.persist_notify.notified().await;
    }

    /// Whether the token file is currently behind memory.
    pub async fn persist_pending(&self) -> bool {
        self.state.lock().await.dirty
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Synthetic tokens use a far-future epoch base so the real-clock expiry
    /// check in mark_proven never treats them as dead.
    const TEST_EPOCH_BASE: i64 = 4_000_000_000;

    fn make_moi_token(iat: i64, exp: i64, jti: &str) -> String {
        use base64::Engine as _;
        // sub/workspace_id are required for a token the server (and now
        // read_valid_file_token) would accept. All tokens here share one
        // identity, so same-identity generation ordering still applies.
        let claims = serde_json::json!({
            "iat": TEST_EPOCH_BASE + iat,
            "exp": TEST_EPOCH_BASE + exp,
            "jti": jti,
            "sub": "user-1",
            "workspace_id": "workspace-1",
        });
        let encoded =
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(claims.to_string().as_bytes());
        format!("moi-user-token-v1.{encoded}.sig")
    }

    fn temp_token_path(tag: &str) -> PathBuf {
        std::env::temp_dir()
            .join(format!(
                "astra-edge-token-manager-{tag}-{}-{:x}",
                std::process::id(),
                fastrand::u64(..)
            ))
            .join("token")
    }

    #[tokio::test]
    async fn stale_renewal_response_is_discarded() {
        let a = make_moi_token(100, 200, "A");
        let b = make_moi_token(100, 200, "B");
        let c = make_moi_token(101, 201, "C");
        let manager = TokenManager::new(a.clone(), Some(b.clone()), temp_token_path("stale"));

        // Renewal was requested with A; a fallback swap to B raced in.
        assert!(manager.swap_to_fallback().await);
        assert_eq!(manager.snapshot().await, b);
        assert_eq!(manager.apply_renewed(&a, c).await, RenewApply::Discarded);
        assert_eq!(
            manager.snapshot().await,
            b,
            "the concurrent switch must win"
        );
    }

    fn runner_token(edge_id: &str, iat: i64, exp: i64, jti: &str) -> String {
        use base64::Engine as _;
        let claims = serde_json::json!({
            "iat": TEST_EPOCH_BASE + iat,
            "exp": TEST_EPOCH_BASE + exp,
            "jti": jti,
            "sub": "user-1",
            "workspace_id": "workspace-1",
            "iss": "moi-backend",
            "edge_agent_id": edge_id,
            "purpose": "edge_registration",
        });
        let encoded =
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(claims.to_string().as_bytes());
        format!("moi-user-token-v1.{encoded}.sig")
    }

    #[tokio::test]
    async fn managed_runners_in_one_workspace_keep_their_own_proven_tokens() {
        let workspace = tempfile::tempdir().unwrap();
        let runner_a = workspace.path().join("runner-a");
        let runner_b = workspace.path().join("runner-b");
        std::fs::create_dir_all(&runner_a).unwrap();
        std::fs::create_dir_all(&runner_b).unwrap();
        let path_a =
            crate::token_renewal::runner_token_file(workspace.path(), None, Some(&runner_a));
        let path_b =
            crate::token_renewal::runner_token_file(workspace.path(), None, Some(&runner_b));
        let shared = crate::token_renewal::runner_token_file(workspace.path(), None, None);
        assert_ne!(path_a, path_b);
        assert_ne!(path_a, shared);
        assert_eq!(path_a, runner_a.join("token"));

        let original_a = runner_token("edge-a", 100, 200, "a-old");
        let renewed_a = runner_token("edge-a", 150, 250, "a-new");
        let proven_b = runner_token("edge-b", 100, 200, "b");
        let manager_a =
            TokenManager::new(renewed_a.clone(), Some(original_a.clone()), path_a.clone());
        manager_a.mark_proven(&renewed_a).await;
        let manager_b = TokenManager::new(proven_b.clone(), None, path_b.clone());
        manager_b.mark_proven(&proven_b).await;

        assert_eq!(std::fs::read_to_string(&path_a).unwrap(), renewed_a);
        assert_eq!(std::fs::read_to_string(&path_b).unwrap(), proven_b);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        assert_eq!(
            crate::token_renewal::read_valid_file_token(&path_a, now).as_deref(),
            Some(renewed_a.as_str()),
            "restarting runner A lost the credential it had renewed"
        );
        assert_ne!(
            crate::token_renewal::read_valid_file_token(&path_a, now).as_deref(),
            Some(original_a.as_str())
        );
    }

    #[tokio::test]
    async fn renewal_applies_and_persists_when_snapshot_matches() {
        let a = make_moi_token(100, 200, "A");
        let c = make_moi_token(101, 201, "C");
        let path = temp_token_path("apply");
        let manager = TokenManager::new(a.clone(), None, path.clone());

        assert_eq!(
            manager.apply_renewed(&a, c.clone()).await,
            RenewApply::Applied
        );
        assert_eq!(manager.snapshot().await, c);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), c);
        assert!(!manager.persist_pending().await);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[tokio::test]
    async fn dirty_state_persists_the_latest_current_not_the_failed_one() {
        // The round-10 lost-update scenario, now structurally impossible:
        // a failed write marks dirty; before the retry runs, the current
        // token changes again; the retry writes the LATEST current because
        // read + write + clear share one critical section.
        let a = make_moi_token(100, 200, "A");
        let c = make_moi_token(101, 201, "C");
        let d = make_moi_token(102, 202, "D");
        let path = temp_token_path("dirty");
        let manager = TokenManager::new(a.clone(), None, path.clone());

        // Force a failed write by making the target's PARENT a file.
        let parent = path.parent().unwrap().to_path_buf();
        std::fs::create_dir_all(parent.parent().unwrap()).unwrap();
        std::fs::write(&parent, "not a dir").unwrap();
        assert_eq!(
            manager.apply_renewed(&a, c.clone()).await,
            RenewApply::AppliedUnpersisted
        );
        assert!(manager.persist_pending().await);

        // Memory moves on to D while the debt is outstanding.
        assert_eq!(
            manager.apply_renewed(&c, d.clone()).await,
            RenewApply::AppliedUnpersisted
        );

        // Unblock the filesystem; the retry must write D (latest), not C.
        std::fs::remove_file(&parent).unwrap();
        assert!(manager.retry_persist().await);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), d);
        assert!(!manager.persist_pending().await);
        let _ = std::fs::remove_dir_all(parent);
    }

    #[tokio::test]
    async fn proven_heal_respects_generation_rule() {
        let old = make_moi_token(100, 200, "A");
        let newer = make_moi_token(101, 201, "B");
        let path = temp_token_path("proven");
        let manager = TokenManager::new(old.clone(), None, path.clone());

        // File holds a STRICTLY newer token (renewal forward progress): a
        // proven-but-older snapshot must not regress it.
        write_token_atomic(&path, &newer).unwrap();
        manager.mark_proven(&old).await;
        assert_eq!(std::fs::read_to_string(&path).unwrap(), newer);

        // Same-generation sibling (double-renew): the proven token wins.
        let sibling = make_moi_token(101, 201, "B2");
        manager.mark_proven(&sibling).await;
        assert_eq!(std::fs::read_to_string(&path).unwrap(), sibling);

        // Non-MOI tokens never touch the file.
        manager.mark_proven("plain-astra-token").await;
        assert_eq!(std::fs::read_to_string(&path).unwrap(), sibling);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn proven_token_repairs_insecure_existing_file_permissions() {
        use std::os::unix::fs::PermissionsExt as _;

        let token = make_moi_token(100, 200, "A");
        let path = temp_token_path("permissions");
        write_token_atomic(&path, &token).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        let manager = TokenManager::new(token.clone(), None, path.clone());

        manager.mark_proven(&token).await;

        assert_eq!(std::fs::read_to_string(&path).unwrap(), token);
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
        assert!(!manager.persist_pending().await);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[tokio::test]
    async fn stale_proven_write_failure_must_not_arm_the_retry_path() {
        // proven != current: a heal-write failure must NOT set dirty, because
        // the retry path writes `current` — arming it from a stale proven
        // snapshot would be pointless (and confusing in logs).
        let a = make_moi_token(100, 200, "A");
        let c = make_moi_token(101, 201, "C");
        let path = temp_token_path("stale-proven");
        // Block writes: parent is a file.
        let parent = path.parent().unwrap().to_path_buf();
        std::fs::create_dir_all(parent.parent().unwrap()).unwrap();
        std::fs::write(&parent, "not a dir").unwrap();
        let manager = TokenManager::new(c.clone(), None, path.clone());

        manager.mark_proven(&a).await; // proven A, current C, write fails
        assert!(
            !manager.persist_pending().await,
            "stale proven must not arm dirty"
        );
        let _ = std::fs::remove_file(&parent);
    }

    #[tokio::test]
    async fn fallback_swap_drops_outstanding_debt_by_design() {
        // An unpersisted current that just failed authentication is not worth
        // persisting, and the unproven fallback must not be persisted either:
        // the swap clears the debt and the file keeps the last persisted
        // value until the fallback proves itself via mark_proven.
        let a = make_moi_token(100, 200, "A");
        let b = make_moi_token(99, 199, "B");
        let c = make_moi_token(101, 201, "C");
        let path = temp_token_path("swap-debt");
        let parent = path.parent().unwrap().to_path_buf();
        std::fs::create_dir_all(parent.parent().unwrap()).unwrap();
        std::fs::write(&parent, "not a dir").unwrap();
        let manager = TokenManager::new(a.clone(), Some(b.clone()), path.clone());

        assert_eq!(
            manager.apply_renewed(&a, c).await,
            RenewApply::AppliedUnpersisted
        );
        assert!(manager.persist_pending().await);
        assert!(manager.swap_to_fallback().await);
        assert!(
            !manager.persist_pending().await,
            "swap must drop the stale debt"
        );
        assert_eq!(manager.snapshot().await, b);
        let _ = std::fs::remove_file(&parent);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_mixed_operations_preserve_invariants() {
        // True-concurrency smoke test: renewal chains, proven heals and
        // persistence retries race across tasks. Afterwards the state must be
        // internally consistent: clean state ⇒ the file holds exactly the
        // current token.
        let base = make_moi_token(100, 200, "gen-0");
        let path = temp_token_path("stress");
        let manager = TokenManager::new(base.clone(), None, path.clone());

        let mut handles = Vec::new();
        // Renewal chain: each task renews from whatever snapshot it sees.
        // Generations are globally monotonic (like real renewals, where the
        // backend always signs now+TTL > the source token's iat/exp).
        let generation = Arc::new(std::sync::atomic::AtomicI64::new(101));
        for round in 0..4u32 {
            let manager = Arc::clone(&manager);
            let generation = Arc::clone(&generation);
            handles.push(tokio::spawn(async move {
                for step in 0..25u32 {
                    let snapshot = manager.snapshot().await;
                    let iat = generation.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    let next = make_moi_token(iat, iat + 100, &format!("gen-{round}-{step}"));
                    let _ = manager.apply_renewed(&snapshot, next).await;
                }
            }));
        }
        // Heal writers racing with renewals.
        for _ in 0..2 {
            let manager = Arc::clone(&manager);
            handles.push(tokio::spawn(async move {
                for _ in 0..25 {
                    let snapshot = manager.snapshot().await;
                    manager.mark_proven(&snapshot).await;
                }
            }));
        }
        // Retry consumer.
        {
            let manager = Arc::clone(&manager);
            handles.push(tokio::spawn(async move {
                for _ in 0..50 {
                    let _ = manager.retry_persist().await;
                    tokio::task::yield_now().await;
                }
            }));
        }
        for handle in handles {
            handle.await.expect("task panicked");
        }
        // Converge and verify: clean ⇒ file == current.
        assert!(manager.retry_persist().await);
        let current = manager.snapshot().await;
        assert_eq!(
            std::fs::read_to_string(&path).expect("token file"),
            current,
            "clean state must mean the file holds the current token"
        );
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[tokio::test]
    async fn fallback_is_one_shot_and_unpersisted_until_proven() {
        let a = make_moi_token(100, 200, "A");
        let b = make_moi_token(99, 199, "B");
        let path = temp_token_path("fallback");
        write_token_atomic(&path, &a).unwrap();
        let manager = TokenManager::new(a.clone(), Some(b.clone()), path.clone());

        assert!(manager.swap_to_fallback().await);
        assert_eq!(manager.snapshot().await, b);
        // File still holds A until B proves itself.
        assert_eq!(std::fs::read_to_string(&path).unwrap(), a);
        // Second failure: no more candidates.
        assert!(!manager.swap_to_fallback().await);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[tokio::test]
    async fn unproven_candidate_restores_the_working_token_without_writing_it() {
        let working = make_moi_token(100, 200, "working");
        let rejected = make_moi_token(300, 400, "rejected");
        let path = temp_token_path("stage");
        write_token_atomic(&path, &working).unwrap();
        let manager = TokenManager::new(working.clone(), None, path.clone());
        assert!(manager.stage_unproven_candidate(rejected.clone()).await);
        assert_eq!(manager.snapshot().await, rejected);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), working);
        assert!(manager.retry_persist().await);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), working);
        assert!(manager.swap_to_fallback().await);
        assert_eq!(manager.snapshot().await, working);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), working);
        assert!(!manager.stage_unproven_candidate(working.clone()).await);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[tokio::test]
    async fn superseded_candidates_never_displace_the_proven_fallback() {
        let path = temp_token_path("superseded");
        let manager = TokenManager::new("old".into(), None, path.clone());
        manager.mark_proven("old").await;
        assert!(manager.stage_unproven_candidate("bad-one".into()).await);
        // A second handoff arrives before the first has authenticated.
        assert!(manager.stage_unproven_candidate("bad-two".into()).await);
        assert_eq!(manager.snapshot().await, "bad-two");
        assert!(manager.swap_to_fallback().await);
        assert_eq!(manager.snapshot().await, "old");
        assert!(!manager.swap_to_fallback().await);
        // Re-submitting a rejected candidate makes it the next attempt again,
        // still backed by the proven credential.
        assert!(manager.stage_unproven_candidate("bad-two".into()).await);
        assert!(manager.swap_to_fallback().await);
        assert_eq!(manager.snapshot().await, "old");
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[tokio::test]
    async fn a_renewed_proven_credential_stays_the_fallback() {
        let old = make_moi_token(100, 200, "old");
        let renewed = make_moi_token(150, 250, "renewed");
        let path = temp_token_path("renewed-fallback");
        let manager = TokenManager::new(old.clone(), None, path.clone());
        manager.mark_proven(&old).await;
        assert_eq!(
            manager.apply_renewed(&old, renewed.clone()).await,
            RenewApply::Applied
        );
        assert!(manager.stage_unproven_candidate("handed-off".into()).await);
        assert!(manager.swap_to_fallback().await);
        assert_eq!(manager.snapshot().await, renewed);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[tokio::test]
    async fn late_authentication_does_not_rewind_a_renewed_credential() {
        let old = make_moi_token(100, 200, "old");
        let renewed = make_moi_token(150, 250, "renewed");
        let path = temp_token_path("late-auth");
        let manager = TokenManager::new(old.clone(), None, path.clone());
        manager.mark_proven(&old).await;
        assert_eq!(
            manager.apply_renewed(&old, renewed.clone()).await,
            RenewApply::Applied
        );
        // The connection that authenticated with the pre-renewal token
        // observes AuthOk only after the replacement is installed.
        manager.mark_proven(&old).await;
        assert_eq!(std::fs::read_to_string(&path).unwrap(), renewed);
        assert!(manager.stage_unproven_candidate("rejected".into()).await);
        assert!(manager.swap_to_fallback().await);
        assert_eq!(manager.snapshot().await, renewed);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[tokio::test]
    async fn late_authentication_does_not_rewind_an_equal_generation_renewal() {
        let old = make_moi_token(100, 200, "old");
        let renewed = make_moi_token(100, 200, "renewed");
        let path = temp_token_path("equal-generation");
        let manager = TokenManager::new(old.clone(), None, path.clone());
        manager.mark_proven(&old).await;
        assert_eq!(
            manager.apply_renewed(&old, renewed.clone()).await,
            RenewApply::Applied
        );
        manager.mark_proven(&old).await;
        assert_eq!(std::fs::read_to_string(&path).unwrap(), renewed);
        assert!(manager.stage_unproven_candidate("rejected".into()).await);
        assert!(manager.swap_to_fallback().await);
        assert_eq!(manager.snapshot().await, renewed);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }
}
