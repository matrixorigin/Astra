//! Cloud preference sync via server REST.
//!
//! Edge-cloud contract: the CLI MUST NOT connect to MatrixOne
//! directly. This module previously built a `sqlx::Pool` and
//! invoked `MatrixOneSyncService` in-process; both moved to the
//! server (`/preferences` endpoints) so the only way the CLI
//! reaches the preference store is through HTTP.
//!
//! ## Sync Flow
//!
//! - **Preferences**: [`try_cloud_pull_preferences`].
//!   Pulls go through [`crate::preferences_client`] now.

use astra_core::sync_poison::recover_mutex_lock;
use astra_services::session_journal;
use astra_services::state_sync::pref_keys;
use astra_services::{
    SyncOutboxDeliverySettlement, SyncOutboxJournalDeltaOutcome, SyncOutboxRecord,
    SyncOutboxSettlementReport, SyncOutboxStatus, SyncOutboxStore,
};
use astra_sync_protocol::{
    MAX_SYNC_OUTBOX_BATCH_EVENTS, SYNC_OUTBOX_BATCH_BODY_LIMIT_BYTES,
    SYNC_OUTBOX_BATCH_SCHEMA_VERSION, SYNC_OUTBOX_SESSION_UNAVAILABLE_ERROR_CODE,
    SyncOutboxBatchResponse, SyncOutboxEventBatch, SyncOutboxReconcileRequest,
};
use astra_turn_core::tool_health_persistence::ToolHealthEntry;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use futures_util::{FutureExt, StreamExt};
use tokio::sync::{mpsc, watch};

use crate::cli::session::session_runtime;
use crate::cli::session::session_side_effects::schedule_journal_ingestion;
use crate::{ExplainMode, SessionState};

const SYNC_OUTBOX_DRAIN_LIMIT: usize = 64;
const SYNC_OUTBOX_LOGIN_PROJECTION_WAIT: Duration = Duration::from_secs(2);
// One full server batch for each concurrent session, still bounded by bytes.
const SYNC_OUTBOX_BACKGROUND_DRAIN_LIMIT: usize =
    MAX_SYNC_OUTBOX_BATCH_EVENTS * SYNC_OUTBOX_MAX_CONCURRENT_SESSIONS;
/// Bound owned record clones retained for one drain, independently of request batches.
const SYNC_OUTBOX_DRAIN_SERIALIZED_BYTE_BUDGET: usize = 4 * 1024 * 1024;
const SYNC_OUTBOX_DRAIN_BACKGROUND_ROUNDS: usize = 4;
const SYNC_OUTBOX_RECORD_DELIVERY_TIMEOUT: Duration = Duration::from_secs(10);
const SYNC_OUTBOX_SERVICE_RETRY_DELAY: Duration = Duration::from_secs(16);
/// Stops starting new work well before the 5 minute outbox in-flight lease so
/// the settlement write still fits inside the lease.
const SYNC_OUTBOX_DELIVERY_DEADLINE: Duration = Duration::from_secs(180);
const SYNC_OUTBOX_DEADLINE_ERROR: &str =
    "sync outbox drain deadline reached before delivery; record stays queued";
const SYNC_OUTBOX_OWNER_REPLACED_ERROR: &str = "cloud login changed during synchronization";
const SYNC_OUTBOX_MAX_CONCURRENT_SESSIONS: usize = 8;
const SYNC_OUTBOX_JOURNAL_INGEST_QUEUE_CAPACITY: usize = 128;
const SYNC_OUTBOX_JOURNAL_INGEST_OVERFLOW_CAPACITY: usize = 1_024;
const SYNC_OUTBOX_JOURNAL_INGEST_BATCH_WINDOW: Duration = Duration::from_millis(25);
/// Bound recovery memory while amortizing the monolithic outbox transaction.
/// A batch pays one parse/rewrite/fsync, never one per source session.
const SYNC_OUTBOX_JOURNAL_RECOVERY_BATCH_SOURCES: usize = 64;
const SYNC_OUTBOX_JOURNAL_INGEST_RETRY_DELAY: Duration = Duration::from_millis(250);
const SYNC_OUTBOX_JOURNAL_INGEST_MAX_RETRY_DELAY: Duration = Duration::from_secs(4);
const SYNC_OUTBOX_JOURNAL_INGEST_MAX_CONSECUTIVE_FAILURES: u32 = 5;
static SYNC_OUTBOX_DRAIN_OWNER: AtomicU64 = AtomicU64::new(0);
static SYNC_OUTBOX_NEXT_DRAIN_OWNER: AtomicU64 = AtomicU64::new(1);
static SYNC_OUTBOX_RETRY_WAKE: Mutex<Option<SyncOutboxRetryWake>> = Mutex::new(None);
#[derive(Debug)]
pub(crate) struct CloudAccessIncident {
    snapshot: crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot,
    reason: SyncOutboxDrainBlocker,
}
pub(crate) type CloudAccessBlock = Arc<CloudAccessIncident>;

impl CloudAccessIncident {
    fn missing_for(
        &self,
        snapshot: &crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot,
    ) -> bool {
        self.reason == SyncOutboxDrainBlocker::MissingAccessToken
            && self.snapshot.same_presentation_owner(snapshot)
    }

    fn pauses(&self, snapshot: &crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot) -> bool {
        &self.snapshot == snapshot && self.reason == SyncOutboxDrainBlocker::CloudAccessRequired
    }

    fn is_current(&self) -> bool {
        self.snapshot.is_current()
            && self.snapshot.legacy_binding.as_ref().is_none_or(|binding| {
                self.snapshot
                    .profile_name
                    .as_deref()
                    .is_some_and(|profile| binding.matches_profile(profile))
            })
    }

    pub(crate) fn current_message(self: &Arc<Self>) -> Option<String> {
        if self.is_current()
            && SYNC_OUTBOX_CLOUD_ACCESS
                .borrow()
                .block
                .as_ref()
                .is_some_and(|current| Arc::ptr_eq(self, current))
        {
            SyncOutboxNotice::Blocked(self.reason).user_notice()
        } else {
            None
        }
    }
}
#[derive(Default)]
pub(crate) struct CloudAccessState {
    pub(crate) block: Option<CloudAccessBlock>,
    // Latest backlog read represented by the active missing-token episode.
    pending_read: u64,
    // Only backlog reads use this order. Credential outcomes are observed at
    // lookup completion, under this watcher's write lock.
    cleared_backlog: Option<(astra_services::OwnerScope, u64)>,
}

impl CloudAccessState {
    fn cleared_through(&self, owner: &astra_services::OwnerScope) -> u64 {
        self.cleared_backlog
            .as_ref()
            .filter(|(scope, _)| scope == owner)
            .map_or(0, |(_, order)| *order)
    }
}

static SYNC_OUTBOX_CLOUD_ACCESS: LazyLock<watch::Sender<CloudAccessState>> =
    LazyLock::new(|| watch::channel(CloudAccessState::default()).0);
// The active owner has a bounded, process-local notice snapshot. Counters
// survive a blocked TUI without queuing every health transition or rereading
// historical records. Recovery re-arms at the producer, before coalescing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SyncOutboxNotice {
    Retrying(u32),
    NewlyTerminal(u32),
    LoginSyncPending,
    JournalProjectionFailed { after: u64, through: u64 },
    Blocked(SyncOutboxDrainBlocker),
}

impl SyncOutboxNotice {
    pub(crate) fn user_notice(self) -> Option<String> {
        let mut report = SyncOutboxDrainReport::default();
        match self {
            Self::Retrying(count) => report.failed = count,
            Self::NewlyTerminal(count) => report.terminal = count,
            Self::LoginSyncPending => {
                report.blocker = Some(SyncOutboxDrainBlocker::LocalSyncPending)
            }
            Self::JournalProjectionFailed { .. } => {
                report.blocker = Some(SyncOutboxDrainBlocker::LocalJournalSync);
            }
            Self::Blocked(blocker) => report.blocker = Some(blocker),
        }
        report.user_notice()
    }
}

#[derive(Clone, Default, PartialEq, Eq)]
struct SyncNoticeState {
    terminal: u64,
    login_pending: u64,
    active_login: Option<u64>,
    login_projected: bool,
    failed_journals: Arc<BTreeMap<String, JournalIncident>>,
    unbound_projection_failure: Option<u64>,
    projection_failures: u64,
    journal_revision: u64,
    retry_notices: u64,
    last_retry_count: u32,
    retrying: bool,
    blocker_revision: u64,
    retry_revision: u64,
    blocker_notices: u64,
    blocker: Option<SyncOutboxDrainBlocker>,
}

impl SyncNoticeState {
    fn blocked(&mut self, blocker: SyncOutboxDrainBlocker) {
        self.blocker_revision += 1;
        if self.blocker.replace(blocker) != Some(blocker) {
            self.blocker_notices += 1;
        }
    }

    #[cfg(test)]
    fn settled(&mut self, report: &SyncOutboxDrainReport) {
        self.apply_delivery(report, Some(&self.clone()), true);
    }

    fn apply_delivery(
        &mut self,
        report: &SyncOutboxDrainReport,
        observed: Option<&Self>,
        can_retry: bool,
    ) {
        if can_retry
            && report.failed > 0
            && !matches!(
                report.blocker,
                Some(
                    SyncOutboxDrainBlocker::CloudAccessRequired
                        | SyncOutboxDrainBlocker::LocalSettlementWrite
                )
            )
        {
            self.retry_revision += 1;
            if !self.retrying {
                self.retrying = true;
                self.retry_notices += 1;
                self.last_retry_count = report.failed;
            }
        }
        if report.status_read
            && matches!(
                self.blocker,
                Some(
                    SyncOutboxDrainBlocker::LocalOutboxRead
                        | SyncOutboxDrainBlocker::LocalStatusRead
                )
            )
            && observed.is_some_and(|prior| self.blocker_revision == prior.blocker_revision)
            && report.blocker != self.blocker
        {
            self.blocker = None;
        }
        match report.blocker {
            Some(
                SyncOutboxDrainBlocker::MissingAccessToken
                | SyncOutboxDrainBlocker::CloudAccessRequired,
            ) => {}
            Some(blocker) => self.blocked(blocker),
            None => {
                let Some(observed) = observed else { return };
                if report.retry_clear && self.retry_revision == observed.retry_revision {
                    self.retrying = false;
                }
                // A different process may have persisted the last settlement.
                // No claimable work alone can also mean an outstanding lease.
                let outbox_confirmed_empty =
                    report.retry_clear && report.remaining_unconfirmed == 0;
                if outbox_confirmed_empty
                    && observed.login_projected
                    && self.active_login == observed.active_login
                {
                    self.active_login = None;
                }
                if self.blocker_revision != observed.blocker_revision {
                    return;
                }
                if report.acked > 0
                    || report.failed > 0
                    || report.terminal > 0
                    || (self.blocker == Some(SyncOutboxDrainBlocker::LocalSettlementWrite)
                        && outbox_confirmed_empty)
                {
                    self.blocker = None;
                }
            }
        }
    }

    fn active_incident(&self, notice: SyncOutboxNotice) -> Option<u64> {
        match notice {
            SyncOutboxNotice::Retrying(_) => self.retrying.then_some(self.retry_notices),
            SyncOutboxNotice::Blocked(blocker) => {
                (self.blocker == Some(blocker)).then_some(self.blocker_notices)
            }
            SyncOutboxNotice::NewlyTerminal(_) => Some(0),
            SyncOutboxNotice::LoginSyncPending => {
                self.active_login.filter(|id| *id == self.login_pending)
            }
            SyncOutboxNotice::JournalProjectionFailed { after, through } => self
                .failed_journals
                .values()
                .map(|failure| failure.notice)
                .chain(self.unbound_projection_failure)
                .any(|id| after < id && id <= through)
                .then_some(through),
        }
    }

    fn notices_since(&self, seen: &Self) -> Vec<SyncOutboxNotice> {
        let mut notices = Vec::new();
        if self.blocker_notices != seen.blocker_notices
            && let Some(blocker) = self.blocker
        {
            notices.push(SyncOutboxNotice::Blocked(blocker));
        }
        if self.retrying && self.retry_notices != seen.retry_notices {
            notices.push(SyncOutboxNotice::Retrying(self.last_retry_count));
        }
        let new_terminal = self.terminal.saturating_sub(seen.terminal);
        if new_terminal > 0 {
            notices.push(SyncOutboxNotice::NewlyTerminal(
                u32::try_from(new_terminal).unwrap_or(u32::MAX),
            ));
        }
        if self.login_pending != seen.login_pending && self.active_login == Some(self.login_pending)
        {
            notices.push(SyncOutboxNotice::LoginSyncPending);
        }
        let journals = SyncOutboxNotice::JournalProjectionFailed {
            after: seen.projection_failures,
            through: self.projection_failures,
        };
        if self.projection_failures != seen.projection_failures
            && self.active_incident(journals).is_some()
        {
            notices.push(journals);
        }
        notices
    }
}

#[derive(Clone)]
struct SyncNoticeSnapshot {
    owner: astra_services::OwnerScope,
    generation: u64,
    state: SyncNoticeState,
}

struct SyncNoticeChannel(watch::Sender<Option<SyncNoticeSnapshot>>);

static SYNC_OUTBOX_NOTICES: LazyLock<SyncNoticeChannel> = LazyLock::new(SyncNoticeChannel::new);

impl SyncNoticeChannel {
    fn new() -> Self {
        Self(watch::channel(None).0)
    }

    fn update(
        &self,
        owner: &astra_services::OwnerScope,
        update: impl FnOnce(&mut SyncNoticeState),
    ) {
        self.update_observed(owner, |state, _| update(state));
    }

    fn update_observed(
        &self,
        owner: &astra_services::OwnerScope,
        update: impl FnOnce(&mut SyncNoticeState, u64),
    ) {
        self.0.send_if_modified(|current| {
            if *owner != astra_services::local_owner_scope() {
                return false;
            }
            if current.as_ref().is_none_or(|notice| notice.owner != *owner) {
                let generation = current
                    .as_ref()
                    .map_or(0, |notice| notice.generation.wrapping_add(1));
                *current = Some(SyncNoticeSnapshot {
                    owner: owner.clone(),
                    generation,
                    state: SyncNoticeState::default(),
                });
            }
            let current = current.as_mut().expect("notice state initialized");
            let state = &mut current.state;
            let before = state.clone();
            update(state, current.generation);
            *state != before
        });
    }

    fn observed(&self, owner: &astra_services::OwnerScope) -> Option<SyncNoticeSnapshot> {
        self.0
            .borrow()
            .as_ref()
            .filter(|s| &s.owner == owner)
            .cloned()
    }

    fn publish_delivery(
        &self,
        auth: &crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot,
        observed: Option<&SyncNoticeSnapshot>,
        report: &SyncOutboxDrainReport,
    ) {
        let owner = &auth.owner_scope;
        // Lock access before notices, as in set_sync_cloud_access_blocker. A late
        // failure may not re-arm a retry notice after another drain pauses delivery.
        let access = SYNC_OUTBOX_CLOUD_ACCESS.borrow();
        let can_retry = !access
            .block
            .as_ref()
            .is_some_and(|block| block.pauses(auth) || block.missing_for(auth));
        self.update_observed(owner, |state, generation| {
            state.terminal = state.terminal.saturating_add(u64::from(report.terminal));
            if auth.is_current() {
                let observed = observed.filter(|s| s.generation == generation && &s.owner == owner);
                state.apply_delivery(report, observed.map(|s| &s.state), can_retry);
            }
        });
    }

    fn subscribe(&self) -> SyncOutboxNotices {
        let mut receiver = self.0.subscribe();
        self.0.send_if_modified(|current| {
            // A replacement observer starts without the previous observer's
            // deduplication state and at the current counts.
            let Some(snapshot) = current.as_mut().filter(|_| self.0.receiver_count() == 1) else {
                return false;
            };
            let state = &mut snapshot.state;
            let had_active_warning = state.retrying || state.blocker.is_some();
            state.retrying = false;
            state.blocker = None;
            had_active_warning
        });
        let seen = receiver.borrow_and_update().clone();
        SyncOutboxNotices { receiver, seen }
    }
}

pub(crate) fn report_new_sync_terminal(owner: &astra_services::OwnerScope, count: u32) {
    if count > 0 {
        SYNC_OUTBOX_NOTICES.update(owner, |state| {
            state.terminal = state.terminal.saturating_add(u64::from(count));
        });
    }
}

pub(crate) struct SyncOutboxNotices {
    receiver: watch::Receiver<Option<SyncNoticeSnapshot>>,
    seen: Option<SyncNoticeSnapshot>,
}

#[derive(Clone, Debug)]
pub(crate) struct QueuedSyncWarning {
    owner: astra_services::OwnerScope,
    generation: u64,
    incident: u64,
    notice: SyncOutboxNotice,
}

impl QueuedSyncWarning {
    pub(crate) fn current_message(&self) -> Option<String> {
        if self.owner != astra_services::local_owner_scope() {
            return None;
        }
        self.message_in(&SYNC_OUTBOX_NOTICES)
    }

    fn message_in(&self, channel: &SyncNoticeChannel) -> Option<String> {
        let current = channel.0.borrow();
        let snapshot = current.as_ref()?;
        (snapshot.owner == self.owner
            && snapshot.generation == self.generation
            && snapshot.state.active_incident(self.notice) == Some(self.incident))
        .then(|| self.notice.user_notice())
        .flatten()
    }
}

pub(crate) fn subscribe_sync_outbox_notices() -> SyncOutboxNotices {
    SYNC_OUTBOX_NOTICES.subscribe()
}

impl SyncOutboxNotices {
    pub(crate) fn queued_warning(&self, notice: SyncOutboxNotice) -> Option<QueuedSyncWarning> {
        let snapshot = self.seen.as_ref()?;
        Some(QueuedSyncWarning {
            owner: snapshot.owner.clone(),
            generation: snapshot.generation,
            incident: snapshot.state.active_incident(notice)?,
            notice,
        })
    }

    pub(crate) async fn recv(
        &mut self,
    ) -> Option<(astra_services::OwnerScope, Vec<SyncOutboxNotice>)> {
        loop {
            self.receiver.changed().await.ok()?;
            let notice = self.receiver.borrow_and_update().clone()?;
            let previous = self.seen.replace(notice.clone());
            let seen = previous
                .filter(|previous| previous.generation == notice.generation)
                .map_or_else(SyncNoticeState::default, |previous| previous.state);
            let fresh = notice.state.notices_since(&seen);
            if !fresh.is_empty() {
                return Some((notice.owner, fresh));
            }
        }
    }
}

pub(crate) async fn check_startup_outbox_health(owner: &astra_services::OwnerScope) {
    if crate::cli::runner_terminal_auth::active().is_some() {
        return;
    }
    let auth = crate::cli::cli_config::cli_utils::cli_owner_auth_snapshot();
    if &auth.owner_scope != owner {
        return;
    }
    let status = match SyncOutboxStore::for_owner(owner) {
        Ok(store) => read_delivery_status(store, &auth).await,
        Err(error) => Err(error),
    };
    if let Err(error) = status {
        tracing::warn!(?error, "could not read local outbox at startup");
        SYNC_OUTBOX_NOTICES.update(owner, |state| {
            state.blocked(SyncOutboxDrainBlocker::LocalOutboxRead);
        });
    }
}

pub(crate) fn subscribe_sync_cloud_access() -> watch::Receiver<CloudAccessState> {
    SYNC_OUTBOX_CLOUD_ACCESS.subscribe()
}

pub(crate) fn sync_cloud_access_is_blocked(
    snapshot: &crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot,
) -> bool {
    if let Some(block) = SYNC_OUTBOX_CLOUD_ACCESS.borrow().block.as_ref()
        && &block.snapshot == snapshot
    {
        return block.pauses(snapshot);
    }
    SYNC_OUTBOX_CLOUD_ACCESS.send_if_modified(|current| {
        if current
            .block
            .as_ref()
            .is_some_and(|block| !block.is_current())
        {
            current.block = None;
            true
        } else {
            false
        }
    });
    false
}

pub(crate) fn block_sync_cloud_access(
    snapshot: &crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot,
) {
    set_sync_cloud_access_blocker(snapshot, None);
}

fn set_sync_cloud_access_blocker(
    snapshot: &crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot,
    // A missing token carries its pending read. HTTP rejection has its own login boundary.
    pending_read: Option<u64>,
) {
    let reason = if pending_read.is_some() {
        SyncOutboxDrainBlocker::MissingAccessToken
    } else {
        SyncOutboxDrainBlocker::CloudAccessRequired
    };
    let incident = CloudAccessIncident {
        snapshot: snapshot.clone(),
        reason,
    };
    SYNC_OUTBOX_CLOUD_ACCESS.send_if_modified(|state| {
        if pending_read.is_some_and(|read| read <= state.cleared_through(&snapshot.owner_scope)) {
            return false;
        }
        let blocked = &mut state.block;
        if !incident.is_current()
            || blocked.as_ref().is_some_and(|block| {
                block.pauses(snapshot)
                    || (pending_read.is_some()
                        && block.reason == SyncOutboxDrainBlocker::CloudAccessRequired
                        && block.is_current())
            })
        {
            return false;
        }
        SYNC_OUTBOX_NOTICES.update(&snapshot.owner_scope, |state| state.retrying = false);
        if let Some(order) = pending_read
            && blocked
                .as_ref()
                .is_some_and(|block| block.missing_for(snapshot) && block.is_current())
        {
            state.pending_read = state.pending_read.max(order);
            return false;
        }
        state.pending_read = pending_read.unwrap_or_default();
        *blocked = Some(Arc::new(incident));
        true
    });
}

// A usable credential supersedes the current miss even if another record is
// still leased. An empty backlog only supersedes misses based on older reads.
fn recover_sync_cloud_access(
    auth: &crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot,
    empty_read: Option<u64>,
) {
    SYNC_OUTBOX_CLOUD_ACCESS.send_if_modified(|state| {
        if !auth.is_current() {
            return false;
        }
        if let Some(order) = empty_read
            && order > state.cleared_through(&auth.owner_scope)
        {
            state.cleared_backlog = Some((auth.owner_scope.clone(), order));
        }
        if state.block.as_ref().is_some_and(|block| {
            block.missing_for(auth) && empty_read.is_none_or(|order| state.pending_read <= order)
        }) {
            state.block = None;
            return true;
        }
        false
    });
}

fn next_sync_observation() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

async fn read_delivery_status(
    store: SyncOutboxStore,
    auth: &crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot,
) -> std::io::Result<(SyncOutboxStatus, u64)> {
    let (status, order) = run_sync_outbox_io(store, |store| {
        store.status_with_observation(next_sync_observation)
    })
    .await?;
    if status.pending == 0 && status.in_flight == 0 {
        recover_sync_cloud_access(auth, Some(order));
    }
    Ok((status, order))
}

pub(crate) fn clear_sync_cloud_access() {
    // A new login must also wake workers using the previous credentials, even
    // if the old credentials had not yet received an access rejection.
    let owner = astra_services::local_owner_scope();
    SYNC_OUTBOX_CLOUD_ACCESS.send_modify(|state| {
        state.cleared_backlog = Some((owner, next_sync_observation()));
        state.block = None;
    });
}

/// Process-local hint queue for the durable journal→outbox projector. A hint
/// can be dropped under pressure because the projector also scans canonical
/// journals on startup and maintains durable source offsets; the fact itself
/// never lives only in this queue.
static SYNC_OUTBOX_JOURNAL_INGEST_DISPATCHER: LazyLock<
    Mutex<Option<mpsc::Sender<JournalIngestHint>>>,
> = LazyLock::new(|| Mutex::new(None));
static SYNC_OUTBOX_JOURNAL_INGEST_OVERFLOW: LazyLock<Mutex<JournalIngestOverflow>> =
    LazyLock::new(|| Mutex::new(JournalIngestOverflow::default()));

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JournalIngestScheduleOutcome {
    /// The terminal keeps a local journal only. No fallback projection is needed.
    LocalOnly,
    Scheduled,
    Coalesced,
    RecoveryScanQueued,
    RuntimeUnavailable,
    InvalidSession,
}

impl JournalIngestScheduleOutcome {
    pub(crate) fn accepted(self) -> bool {
        matches!(
            self,
            Self::LocalOnly | Self::Scheduled | Self::Coalesced | Self::RecoveryScanQueued
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct JournalIngestHint {
    owner_id: String,
    session_id: String,
}

impl JournalIngestHint {
    fn new(owner_scope: &astra_services::OwnerScope, session_id: impl Into<String>) -> Self {
        Self {
            owner_id: owner_scope.id().to_string(),
            session_id: session_id.into(),
        }
    }

    fn owner_scope(&self) -> astra_services::OwnerScope {
        astra_services::OwnerScope::user(self.owner_id.clone())
            .expect("journal ingest hints only capture validated owner scopes")
    }
}

#[derive(Default)]
struct JournalIngestOverflow {
    sessions: BTreeSet<JournalIngestHint>,
    reconcile_all: bool,
    reconcile_owner_ids: BTreeSet<String>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct JournalIncident {
    notice: u64,
    // None means the append itself was unconfirmed; no projector cursor can prove it.
    marker_end: Option<u64>,
    revision: u64,
}

fn notify_login_projection_failure(
    owner: &astra_services::OwnerScope,
    session_id: Option<&str>,
    marker_end: Option<u64>,
) {
    SYNC_OUTBOX_NOTICES.update(owner, |state| {
        if let Some(id) = session_id {
            state.journal_revision += 1;
            let failed = Arc::make_mut(&mut state.failed_journals);
            if let Some(existing) = failed.get_mut(id) {
                // Only the append that observed an uncertain incident may supply its replacement boundary.
                existing.marker_end = existing.marker_end.zip(marker_end).map(|(a, b)| a.max(b));
                existing.revision = state.journal_revision;
                return;
            }
            if failed.len() == SYNC_OUTBOX_JOURNAL_INGEST_OVERFLOW_CAPACITY {
                failed.pop_first();
            }
            failed.insert(
                id.to_owned(),
                JournalIncident {
                    notice: state.projection_failures + 1,
                    marker_end,
                    revision: state.journal_revision,
                },
            );
        } else {
            state.unbound_projection_failure = Some(state.projection_failures + 1);
        }
        state.projection_failures += 1;
    });
}

fn defer_journal_ingest_hint(session_id: String) -> JournalIngestScheduleOutcome {
    let owner_scope = astra_services::local_owner_scope();
    defer_journal_ingest_hint_for_owner(&owner_scope, session_id)
}

fn defer_journal_ingest_hint_for_owner(
    owner_scope: &astra_services::OwnerScope,
    session_id: String,
) -> JournalIngestScheduleOutcome {
    let hint = JournalIngestHint::new(owner_scope, session_id);
    let mut overflow = recover_mutex_lock(&SYNC_OUTBOX_JOURNAL_INGEST_OVERFLOW);
    if overflow.sessions.contains(&hint) {
        return JournalIngestScheduleOutcome::Coalesced;
    }
    if overflow.sessions.len() < SYNC_OUTBOX_JOURNAL_INGEST_OVERFLOW_CAPACITY {
        overflow.sessions.insert(hint);
        return JournalIngestScheduleOutcome::Coalesced;
    }

    // The canonical journals and their source offsets are durable. Once the
    // bounded hint set saturates, one full reconciliation marker represents
    // every further session without retaining attacker-controlled IDs.
    overflow.reconcile_all = true;
    overflow
        .reconcile_owner_ids
        .insert(owner_scope.id().to_string());
    JournalIngestScheduleOutcome::RecoveryScanQueued
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum JournalIngestFailureDisposition {
    RetryAfter(Duration),
    QuarantineUntilNewHint,
}

#[derive(Default)]
struct JournalIngestRetryBudget {
    consecutive_failures: BTreeMap<String, u32>,
}

impl JournalIngestRetryBudget {
    fn observe_success(&mut self, session_id: &str) {
        self.consecutive_failures.remove(session_id);
    }

    fn observe_failure(&mut self, session_id: &str) -> JournalIngestFailureDisposition {
        let failures = self
            .consecutive_failures
            .entry(session_id.to_string())
            .and_modify(|failures| *failures = failures.saturating_add(1))
            .or_insert(1);
        if *failures >= SYNC_OUTBOX_JOURNAL_INGEST_MAX_CONSECUTIVE_FAILURES {
            self.consecutive_failures.remove(session_id);
            return JournalIngestFailureDisposition::QuarantineUntilNewHint;
        }
        let multiplier = 2u32.pow(failures.saturating_sub(1));
        JournalIngestFailureDisposition::RetryAfter(std::cmp::min(
            SYNC_OUTBOX_JOURNAL_INGEST_RETRY_DELAY * multiplier,
            SYNC_OUTBOX_JOURNAL_INGEST_MAX_RETRY_DELAY,
        ))
    }
}

struct SyncOutboxDrainScheduleGuard {
    owner: u64,
}

impl Drop for SyncOutboxDrainScheduleGuard {
    fn drop(&mut self) {
        let _ = SYNC_OUTBOX_DRAIN_OWNER.compare_exchange(
            self.owner,
            0,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
}

struct SyncOutboxRetryWake {
    deadline: u64,
    token: u64,
}

struct SyncOutboxRetryWakeGuard {
    token: u64,
}

impl Drop for SyncOutboxRetryWakeGuard {
    fn drop(&mut self) {
        let mut wake = recover_mutex_lock(&SYNC_OUTBOX_RETRY_WAKE);
        if wake.as_ref().is_some_and(|wake| wake.token == self.token) {
            *wake = None;
        }
    }
}

/// Deliberately detach bounded, durable outbox work from the initiating turn.
///
/// Scheduling is backpressured by the drain/wake ownership guards. The outbox
/// itself is durable, so runtime shutdown may cancel this task without losing
/// the queued records; a later process reclaims stale in-flight records.
fn spawn_detached_tracked(
    handle: &tokio::runtime::Handle,
    fut: impl Future<Output = ()> + Send + 'static,
) {
    let task = handle.spawn(async move {
        let result = std::panic::AssertUnwindSafe(fut).catch_unwind().await;
        if let Err(err) = result {
            let msg = err
                .downcast_ref::<&str>()
                .copied()
                .or_else(|| err.downcast_ref::<String>().map(|s| s.as_str()));
            tracing::error!(
                panic = msg.unwrap_or("unknown"),
                "sync-outbox background task panicked; restart CLI to recover"
            );
        }
    });
    drop(task);
}

/// Run the complete local outbox transaction on Tokio's blocking pool.
///
/// `SyncOutboxStore` intentionally exposes synchronous, durable filesystem
/// transactions. Moving only the lock polling sleep would still leave file
/// open/read/write/rename/fsync on an async worker, so async callers cross the
/// boundary here around the whole store operation.
async fn run_sync_outbox_io<T>(
    store: SyncOutboxStore,
    operation: impl FnOnce(SyncOutboxStore) -> std::io::Result<T> + Send + 'static,
) -> std::io::Result<T>
where
    T: Send + 'static,
{
    tokio::task::spawn_blocking(move || operation(store))
        .await
        .map_err(|error| std::io::Error::other(format!("sync outbox worker failed: {error}")))?
}

/// Notify the journal→outbox projector that a canonical session journal gained
/// durable records. This never performs an outbox fsync on the initiating
/// turn. The notification is merely a latency hint: durable source offsets
/// plus startup reconciliation make a full process crash recoverable.
pub(crate) fn schedule_sync_outbox_journal_ingestion(
    session_id: &str,
) -> JournalIngestScheduleOutcome {
    let owner_scope = astra_services::local_owner_scope();
    schedule_sync_outbox_journal_ingestion_for_owner(&owner_scope, session_id)
}

pub(crate) fn schedule_sync_outbox_journal_ingestion_for_owner(
    owner_scope: &astra_services::OwnerScope,
    session_id: &str,
) -> JournalIngestScheduleOutcome {
    if crate::cli::runner_terminal_auth::active().is_some() {
        return JournalIngestScheduleOutcome::LocalOnly;
    }
    if session_id.trim().is_empty() {
        return JournalIngestScheduleOutcome::InvalidSession;
    }
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        tracing::warn!(
            target: "astra_cli::cloud_sync",
            session_id,
            "journal outbox projection was deferred because no Tokio runtime is active"
        );
        return JournalIngestScheduleOutcome::RuntimeUnavailable;
    };
    let hint = JournalIngestHint::new(owner_scope, session_id);
    let sender = journal_ingest_sender(&handle);
    match sender.try_send(hint) {
        Ok(()) => JournalIngestScheduleOutcome::Scheduled,
        Err(mpsc::error::TrySendError::Full(hint)) => {
            defer_journal_ingest_hint_for_owner(&hint.owner_scope(), hint.session_id)
        }
        Err(mpsc::error::TrySendError::Closed(hint)) => {
            // Runtime teardown can close a previously global sender. Keep the
            // source in the overflow set; the next active runtime recreates
            // the worker and reconciles it from the canonical journal.
            let outcome = defer_journal_ingest_hint_for_owner(&hint.owner_scope(), hint.session_id);
            *recover_mutex_lock(&SYNC_OUTBOX_JOURNAL_INGEST_DISPATCHER) = None;
            outcome
        }
    }
}

/// Start a non-blocking recovery scan for every locally owned journal. This is
/// deliberately separate from live enqueue: it closes the crash window where
/// a durable journal append happened after the last in-memory hint but before
/// the projector wrote the derived outbox record.
pub(crate) fn schedule_sync_outbox_journal_reconcile_all() {
    if crate::cli::runner_terminal_auth::active().is_some() {
        return;
    }
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        return;
    };
    let owner_scope = astra_services::local_owner_scope();
    spawn_detached_tracked(&handle, async move {
        let scan_owner = owner_scope.clone();
        let sessions = match tokio::task::spawn_blocking(move || {
            session_journal::list_sessions_for_owner(&scan_owner)
        })
        .await
        {
            Ok(Ok(sessions)) => sessions,
            Ok(Err(error)) => {
                tracing::warn!(
                    target: "astra_cli::cloud_sync",
                    ?error,
                    "could not list local journals for sync-outbox recovery"
                );
                return;
            }
            Err(error) => {
                tracing::warn!(
                    target: "astra_cli::cloud_sync",
                    ?error,
                    "journal recovery worker did not complete"
                );
                return;
            }
        };
        for session_id in sessions {
            let _ = schedule_sync_outbox_journal_ingestion_for_owner(&owner_scope, &session_id);
        }
    });
}

fn journal_ingest_sender(handle: &tokio::runtime::Handle) -> mpsc::Sender<JournalIngestHint> {
    let mut slot = recover_mutex_lock(&SYNC_OUTBOX_JOURNAL_INGEST_DISPATCHER);
    if let Some(sender) = slot.as_ref().filter(|sender| !sender.is_closed()) {
        return sender.clone();
    }
    let (sender, receiver) = mpsc::channel(SYNC_OUTBOX_JOURNAL_INGEST_QUEUE_CAPACITY);
    handle.spawn(run_sync_outbox_journal_ingest_worker(receiver));
    *slot = Some(sender.clone());
    sender
}

async fn run_sync_outbox_journal_ingest_worker(mut receiver: mpsc::Receiver<JournalIngestHint>) {
    let mut pending_sessions = BTreeSet::new();
    let mut delayed_sessions = BTreeMap::<JournalIngestHint, tokio::time::Instant>::new();
    let mut retry_budget = JournalIngestRetryBudget::default();
    loop {
        let now = tokio::time::Instant::now();
        let ready_after_backoff = delayed_sessions
            .iter()
            .filter(|(_, deadline)| **deadline <= now)
            .map(|(hint, _)| hint.clone())
            .collect::<Vec<_>>();
        for hint in ready_after_backoff {
            delayed_sessions.remove(&hint);
            pending_sessions.insert(hint);
        }

        if pending_sessions.is_empty() {
            if let Some(next_retry) = delayed_sessions.values().min().copied() {
                tokio::select! {
                    hint = receiver.recv() => match hint {
                        Some(hint) => {
                            if !delayed_sessions.contains_key(&hint) {
                                pending_sessions.insert(hint);
                            }
                        }
                        None => break,
                    },
                    _ = tokio::time::sleep_until(next_retry) => continue,
                }
            } else {
                match receiver.recv().await {
                    Some(hint) => {
                        pending_sessions.insert(hint);
                    }
                    None => break,
                }
            }
        }

        let deadline = tokio::time::sleep(SYNC_OUTBOX_JOURNAL_INGEST_BATCH_WINDOW);
        tokio::pin!(deadline);
        loop {
            tokio::select! {
                hint = receiver.recv() => match hint {
                    Some(hint) => {
                        if !delayed_sessions.contains_key(&hint) {
                            pending_sessions.insert(hint);
                        }
                    }
                    None => break,
                },
                _ = &mut deadline => break,
            }
        }
        let overflow = std::mem::take(&mut *recover_mutex_lock(
            &SYNC_OUTBOX_JOURNAL_INGEST_OVERFLOW,
        ));
        for hint in overflow.sessions {
            if !delayed_sessions.contains_key(&hint) {
                pending_sessions.insert(hint);
            }
        }
        if overflow.reconcile_all {
            for owner_id in overflow.reconcile_owner_ids {
                let owner_scope = astra_services::OwnerScope::user(owner_id.clone())
                    .expect("overflow owner ids came from validated owner scopes");
                let scan_owner = owner_scope.clone();
                match tokio::task::spawn_blocking(move || {
                    session_journal::list_sessions_for_owner(&scan_owner)
                })
                .await
                {
                    Ok(Ok(sessions)) => {
                        for session_id in sessions {
                            let hint = JournalIngestHint::new(&owner_scope, session_id);
                            if !delayed_sessions.contains_key(&hint) {
                                pending_sessions.insert(hint);
                            }
                        }
                    }
                    Ok(Err(error)) => tracing::warn!(
                        target: "astra_cli::cloud_sync",
                        owner_id,
                        ?error,
                        "bounded journal-ingest overflow recovery scan failed"
                    ),
                    Err(error) => tracing::warn!(
                        target: "astra_cli::cloud_sync",
                        owner_id,
                        ?error,
                        "bounded journal-ingest overflow recovery task stopped"
                    ),
                }
            }
        }

        let mut sessions_by_owner = BTreeMap::<String, Vec<String>>::new();
        for hint in std::mem::take(&mut pending_sessions) {
            sessions_by_owner
                .entry(hint.owner_id)
                .or_default()
                .push(hint.session_id);
        }
        for (owner_id, sessions) in sessions_by_owner {
            let owner_scope = astra_services::OwnerScope::user(owner_id.clone())
                .expect("pending owner ids came from validated owner scopes");
            for batch in sessions.chunks(SYNC_OUTBOX_JOURNAL_RECOVERY_BATCH_SOURCES) {
                let mut projected_any = false;
                for (session_id, outcome) in
                    reconcile_sync_outbox_journals_for_owner(&owner_scope, batch).await
                {
                    let hint = JournalIngestHint {
                        owner_id: owner_id.clone(),
                        session_id,
                    };
                    let retry_key = format!("{}\0{}", hint.owner_id, hint.session_id);
                    match outcome {
                        Ok(projected) => {
                            retry_budget.observe_success(&retry_key);
                            projected_any |= projected.advanced;
                        }
                        Err(error) => match retry_budget.observe_failure(&retry_key) {
                            JournalIngestFailureDisposition::RetryAfter(delay) => {
                                tracing::warn!(
                                    target: "astra_cli::cloud_sync",
                                    owner_id = hint.owner_id,
                                    session_id = hint.session_id,
                                    ?error,
                                    retry_after_ms = delay.as_millis(),
                                    "journal-to-outbox projection failed; retry remains bounded"
                                );
                                delayed_sessions.insert(hint, tokio::time::Instant::now() + delay);
                            }
                            JournalIngestFailureDisposition::QuarantineUntilNewHint => {
                                tracing::error!(
                                    target: "astra_cli::cloud_sync",
                                    owner_id = hint.owner_id,
                                    session_id = hint.session_id,
                                    ?error,
                                    "journal-to-outbox projection exhausted its retry budget; canonical journal remains durable and a new journal hint or process recovery will retry"
                                );
                            }
                        },
                    }
                }
                if projected_any && astra_services::local_owner_scope().id() == owner_id {
                    schedule_sync_outbox_drain();
                }
                // A startup recovery with hundreds of sources must remain
                // cooperative with the foreground turn and TUI runtime.
                tokio::task::yield_now().await;
            }
        }
    }
}

pub(crate) async fn reconcile_sync_outbox_journal(
    session_id: &str,
) -> Result<bool, std::io::Error> {
    let owner_scope = astra_services::local_owner_scope();
    reconcile_sync_outbox_journals_for_owner(&owner_scope, &[session_id.to_string()])
        .await
        .into_iter()
        .next()
        .map(|(_, outcome)| outcome.map(|p| p.advanced))
        .unwrap_or_else(|| {
            Err(std::io::Error::other(
                "journal reconciliation produced no outcome",
            ))
        })
}

struct JournalProjection {
    advanced: bool,
    end: u64,
}

async fn reconcile_sync_outbox_journals_for_owner(
    owner_scope: &astra_services::OwnerScope,
    session_ids: &[String],
) -> Vec<(String, std::io::Result<JournalProjection>)> {
    let observed = SYNC_OUTBOX_NOTICES.observed(owner_scope);
    let owner = owner_scope.clone();
    let sessions = session_ids.to_vec();
    match tokio::task::spawn_blocking(move || project_journals_blocking(&owner, &sessions)).await {
        Ok(outcomes) => {
            if let Some(observed) = observed.filter(|s| !s.state.failed_journals.is_empty()) {
                SYNC_OUTBOX_NOTICES.update_observed(owner_scope, |state, generation| {
                    if generation != observed.generation {
                        return;
                    }
                    for (id, result) in &outcomes {
                        if let Ok(projection) = result
                            && let Some(incident) = observed.state.failed_journals.get(id)
                            && incident.marker_end.is_some_and(|end| projection.end >= end)
                            && state.failed_journals.get(id) == Some(incident)
                        {
                            Arc::make_mut(&mut state.failed_journals).remove(id);
                        }
                    }
                });
            }
            outcomes
        }
        Err(error) => session_ids
            .iter()
            .cloned()
            .map(|session_id| {
                (
                    session_id,
                    Err(std::io::Error::other(format!(
                        "journal projection worker failed: {error}"
                    ))),
                )
            })
            .collect(),
    }
}

/// Project only durable journal contents, including for callers without a
/// runtime. Async callers must run this complete operation on the blocking pool.
pub(crate) fn reconcile_sync_outbox_journals_for_owner_blocking(
    owner_scope: &astra_services::OwnerScope,
    session_ids: &[String],
) -> Vec<(String, Result<bool, std::io::Error>)> {
    project_journals_blocking(owner_scope, session_ids)
        .into_iter()
        .map(|(id, r)| (id, r.map(|p| p.advanced)))
        .collect()
}

fn project_journals_blocking(
    owner_scope: &astra_services::OwnerScope,
    session_ids: &[String],
) -> Vec<(String, std::io::Result<JournalProjection>)> {
    const STALE_OFFSET_RETRIES: usize = 3;
    if session_ids.is_empty() {
        return Vec::new();
    }
    let store = match SyncOutboxStore::for_owner(owner_scope) {
        Ok(store) => store,
        Err(error) => {
            return session_ids
                .iter()
                .cloned()
                .map(|session_id| {
                    (
                        session_id,
                        Err(std::io::Error::new(error.kind(), error.to_string())),
                    )
                })
                .collect();
        }
    };
    let mut pending = session_ids.iter().cloned().collect::<BTreeSet<_>>();
    let mut outcomes = BTreeMap::<String, std::io::Result<JournalProjection>>::new();
    for attempt in 0..STALE_OFFSET_RETRIES {
        if pending.is_empty() {
            break;
        }
        let current_sessions = pending.iter().cloned().collect::<Vec<_>>();
        pending.clear();
        let offsets = match store.journal_source_offsets(&current_sessions) {
            Ok(offsets) => offsets,
            Err(error) => {
                let message = error.to_string();
                for session_id in current_sessions {
                    outcomes.insert(
                        session_id,
                        Err(std::io::Error::new(error.kind(), message.clone())),
                    );
                }
                break;
            }
        };
        let mut deltas = Vec::new();
        for session_id in current_sessions {
            let offset = offsets.get(&session_id).copied().unwrap_or(0);
            let delta = astra_services::sync_outbox::prepare_journal_delta_for_owner(
                owner_scope,
                &session_id,
                offset,
            );
            match delta {
                Ok(delta) if delta.next_offset() == offset => {
                    outcomes.insert(
                        session_id,
                        Ok(JournalProjection {
                            advanced: false,
                            end: offset,
                        }),
                    );
                }
                Ok(delta) => deltas.push(delta),
                Err(error) => {
                    outcomes.insert(session_id, Err(error));
                }
            }
        }
        if deltas.is_empty() {
            continue;
        }
        let batch_outcome = store.append_journal_deltas(deltas);
        match batch_outcome {
            Ok(batch_outcome) => {
                let mut newly_terminal = 0usize;
                for (session_id, outcome) in batch_outcome.outcomes {
                    match outcome {
                        SyncOutboxJournalDeltaOutcome::Appended {
                            end,
                            poisoned,
                            skipped,
                            ..
                        } => {
                            newly_terminal = newly_terminal
                                .saturating_add(poisoned)
                                .saturating_add(skipped);
                            outcomes.insert(
                                session_id,
                                Ok(JournalProjection {
                                    advanced: true,
                                    end,
                                }),
                            );
                        }
                        SyncOutboxJournalDeltaOutcome::StaleSourceOffset { .. } => {
                            if attempt + 1 < STALE_OFFSET_RETRIES {
                                pending.insert(session_id);
                            } else {
                                outcomes.insert(
                                    session_id,
                                    Err(std::io::Error::other(
                                        "sync outbox journal source offset changed repeatedly during projection",
                                    )),
                                );
                            }
                        }
                    }
                }
                if newly_terminal > 0 {
                    report_new_sync_terminal(
                        owner_scope,
                        u32::try_from(newly_terminal).unwrap_or(u32::MAX),
                    );
                }
            }
            Err(error) => {
                let message = error.to_string();
                for session_id in session_ids {
                    outcomes
                        .entry(session_id.clone())
                        .or_insert_with(|| Err(std::io::Error::new(error.kind(), message.clone())));
                }
            }
        }
        if !pending.is_empty() && attempt + 1 < STALE_OFFSET_RETRIES {
            std::thread::sleep(Duration::from_millis(5 * (attempt as u64 + 1)));
        }
    }
    session_ids
        .iter()
        .cloned()
        .map(|session_id| {
            let outcome = outcomes.remove(&session_id).unwrap_or_else(|| {
                Err(std::io::Error::other(
                    "journal reconciliation produced no terminal outcome",
                ))
            });
            (session_id, outcome)
        })
        .collect()
}

pub(crate) struct SyncOutboxDiagnostics {
    pub status: SyncOutboxStatus,
    pub sources: BTreeMap<String, std::io::Result<Vec<std::path::PathBuf>>>,
}

pub(crate) async fn read_sync_outbox_diagnostics() -> std::io::Result<SyncOutboxDiagnostics> {
    let owner = astra_services::local_owner_scope();
    run_sync_outbox_io(SyncOutboxStore::for_owner(&owner)?, move |store| {
        let status = store.status()?;
        let mut sources = BTreeMap::new();
        for location in &status.skipped_journal_locations {
            sources
                .entry(location.session_id.clone())
                .or_insert_with(|| location.retained_source_paths(&owner));
        }
        Ok(SyncOutboxDiagnostics { status, sources })
    })
    .await
}

/// Result from cloud pull attempt at session start.
pub(crate) struct CloudPullResult {
    /// True when the server's preferences endpoint responded
    /// successfully (regardless of whether it returned data).
    pub cloud_reachable: bool,
}

#[must_use = "sync drain outcomes must be surfaced or deliberately handled"]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct SyncOutboxDrainReport {
    pub cloud_configured: bool,
    pub attempted: u32,
    pub acked: u32,
    pub failed: u32,
    pub terminal: u32,
    /// A durable status read found no pending or in-flight record with a delivery error.
    pub retry_clear: bool,
    pub status_read: bool,
    pub remaining_ready: u32,
    pub remaining_unconfirmed: u32,
    pub blocker: Option<SyncOutboxDrainBlocker>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SyncOutboxDrainBlocker {
    MissingAccessToken,
    CloudAccessRequired,
    InvalidCloudBaseUrl,
    LocalOutboxRead,
    LocalSettlementWrite,
    LocalStatusRead,
    LocalJournalSync,
    LocalSyncPending,
}

impl SyncOutboxDrainBlocker {
    fn retry_delay(self) -> Option<Duration> {
        match self {
            Self::LocalOutboxRead
            | Self::LocalSettlementWrite
            | Self::LocalStatusRead
            | Self::LocalJournalSync
            | Self::LocalSyncPending => Some(SYNC_OUTBOX_SERVICE_RETRY_DELAY),
            Self::MissingAccessToken | Self::CloudAccessRequired | Self::InvalidCloudBaseUrl => {
                None
            }
        }
    }
}

impl SyncOutboxDrainReport {
    fn observe_status(&mut self, status: &SyncOutboxStatus) {
        self.status_read = true;
        self.retry_clear = status.last_pending_failure.is_none();
        self.remaining_ready = status.claimable.min(u64::from(u32::MAX)) as u32;
        self.remaining_unconfirmed = status
            .pending
            .saturating_add(status.in_flight)
            .min(u64::from(u32::MAX)) as u32;
        if self.blocker == Some(SyncOutboxDrainBlocker::LocalSettlementWrite) {
            // A peer may already have settled the batch whose local write failed.
            if self.remaining_unconfirmed == 0 {
                self.failed = 0;
                self.blocker = None;
            }
        } else if self.retry_clear {
            self.failed = 0;
        }
    }

    pub(crate) fn is_incomplete(&self) -> bool {
        self.failed > 0 || self.terminal > 0 || self.blocker.is_some()
    }

    fn can_retry_automatically(&self) -> bool {
        self.failed > 0 && self.blocker.is_none()
    }

    pub(crate) fn user_notice(&self) -> Option<String> {
        if !self.is_incomplete() {
            return None;
        }
        let detail = match self.blocker {
            Some(SyncOutboxDrainBlocker::MissingAccessToken) => {
                "no authenticated cloud token was available".to_string()
            }
            Some(SyncOutboxDrainBlocker::CloudAccessRequired) => {
                "cloud authentication or access was rejected".to_string()
            }
            Some(SyncOutboxDrainBlocker::InvalidCloudBaseUrl) => {
                "the configured cloud URL is invalid".to_string()
            }
            Some(SyncOutboxDrainBlocker::LocalOutboxRead) => {
                "the local sync outbox could not be read".to_string()
            }
            Some(SyncOutboxDrainBlocker::LocalSettlementWrite) => {
                "delivery results could not be persisted locally".to_string()
            }
            Some(SyncOutboxDrainBlocker::LocalStatusRead) => {
                "the remaining local sync status could not be read".to_string()
            }
            Some(SyncOutboxDrainBlocker::LocalJournalSync) => {
                "local journal synchronization could not be confirmed".to_string()
            }
            Some(SyncOutboxDrainBlocker::LocalSyncPending) => {
                "recent synchronization is still in progress or unconfirmed".to_string()
            }
            None if self.failed > 0 && self.terminal > 0 => format!(
                "{} item(s) will be retried and {} could not be synchronized",
                self.failed, self.terminal
            ),
            None if self.failed > 0 => format!(
                "{} queued record(s) could not yet be confirmed by the server",
                self.failed
            ),
            None => format!("{} item(s) could not be synchronized", self.terminal),
        };
        let recovery = if self.can_retry_automatically() && self.terminal > 0 {
            "Retryable items remain queued. Run `astra doctor` for details about the others."
        } else if self.can_retry_automatically() {
            "They remain queued for background retry."
        } else if matches!(
            self.blocker,
            Some(
                SyncOutboxDrainBlocker::MissingAccessToken
                    | SyncOutboxDrainBlocker::CloudAccessRequired
            )
        ) {
            "Check cloud access if needed, then use /login in this session to resume synchronization."
        } else if self.blocker == Some(SyncOutboxDrainBlocker::InvalidCloudBaseUrl) {
            "Check the configured server address."
        } else if self.blocker == Some(SyncOutboxDrainBlocker::LocalJournalSync) {
            "Check local storage or run `astra doctor` for details."
        } else if self.blocker == Some(SyncOutboxDrainBlocker::LocalSyncPending) {
            "It may continue in the background; check sync status if needed."
        } else if self.blocker.is_some() {
            "Astra will retry. Run `astra doctor` if the problem continues."
        } else {
            "Run `astra doctor` for details."
        };
        Some(format!("Cloud sync is incomplete: {detail}. {recovery}"))
    }
}

pub(crate) fn schedule_sync_outbox_drain() {
    schedule_sync_outbox_drain_after(Duration::ZERO);
}

fn schedule_sync_outbox_drain_after(delay: Duration) {
    if resolve_cloud_base().is_none() {
        return;
    }
    let auth_snapshot = crate::cli::cli_config::cli_utils::cli_owner_auth_snapshot();
    if sync_cloud_access_is_blocked(&auth_snapshot) {
        return;
    }
    if !delay.is_zero() {
        schedule_sync_outbox_retry_wake(delay);
        return;
    }
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        tracing::warn!(
            target: "astra_cli::cloud_sync",
            "sync outbox drain was not scheduled because no Tokio runtime is active"
        );
        return;
    };
    let Some(schedule_guard) = try_claim_sync_outbox_drain_schedule() else {
        // A running drain may already have observed an empty outbox. Reuse
        // the existing coalesced wake so a concurrent enqueue is not lost.
        schedule_sync_outbox_retry_wake(SYNC_OUTBOX_SERVICE_RETRY_DELAY);
        return;
    };
    spawn_detached_tracked(&handle, async move {
        let mut blocker = None;
        for _ in 0..SYNC_OUTBOX_DRAIN_BACKGROUND_ROUNDS {
            if !auth_snapshot.is_current() {
                break;
            }
            let report = try_drain_sync_outbox_for_snapshot(
                SYNC_OUTBOX_BACKGROUND_DRAIN_LIMIT,
                &auth_snapshot,
            )
            .await;
            blocker = report.blocker;
            if report.attempted > 0 && report.is_incomplete() {
                tracing::warn!(
                    target: "astra_cli::cloud_sync",
                    attempted = report.attempted,
                    acked = report.acked,
                    failed = report.failed,
                    terminal = report.terminal,
                    blocker = ?report.blocker,
                    "background sync outbox drain did not fully converge"
                );
            }
            if !auth_snapshot.is_current()
                || blocker.is_some()
                || !report.cloud_configured
                || report.remaining_ready == 0
                || report.attempted == 0
            {
                break;
            }
        }
        drop(schedule_guard);
        let next_delay = if !auth_snapshot.is_current() {
            None
        } else if let Some(blocker) = blocker {
            blocker.retry_delay()
        } else {
            let owner = &auth_snapshot.owner_scope;
            let observed = SYNC_OUTBOX_NOTICES.observed(owner);
            match SyncOutboxStore::for_owner(owner) {
                Ok(store) => match read_delivery_status(store, &auth_snapshot).await {
                    Ok((status, _)) => {
                        if auth_snapshot.is_current() {
                            let mut report = SyncOutboxDrainReport::default();
                            report.observe_status(&status);
                            SYNC_OUTBOX_NOTICES.publish_delivery(
                                &auth_snapshot,
                                observed.as_ref(),
                                &report,
                            );
                        }
                        next_sync_outbox_drain_delay(&status)
                    }
                    Err(error) => {
                        tracing::warn!(target: "astra_cli::cloud_sync", ?error, "failed to read sync outbox status while scheduling the next drain");
                        Some(SYNC_OUTBOX_SERVICE_RETRY_DELAY)
                    }
                },
                Err(error) => {
                    tracing::warn!(target: "astra_cli::cloud_sync", ?error, "failed to resolve owner-scoped sync outbox while scheduling the next drain");
                    None
                }
            }
        };
        if !auth_snapshot.is_current() {
            // A newer login may have observed these records while they were
            // still claimed by this worker. Hand them back to its identity.
            schedule_sync_outbox_drain();
        } else if let Some(delay) = next_delay {
            schedule_sync_outbox_drain_after(delay);
        }
    });
}

fn schedule_sync_outbox_retry_wake(delay: Duration) {
    let Some(now) = unix_ms() else {
        return;
    };
    let deadline = now.saturating_add(delay.as_millis().min(u128::from(u64::MAX)) as u64);
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        tracing::warn!(
            target: "astra_cli::cloud_sync",
            "sync outbox retry wake was not scheduled because no Tokio runtime is active"
        );
        return;
    };
    let Some(wake_guard) = claim_sync_outbox_retry_wake_deadline(deadline) else {
        return;
    };
    spawn_detached_tracked(&handle, async move {
        tokio::time::sleep(delay).await;
        let wake = {
            let mut current = recover_mutex_lock(&SYNC_OUTBOX_RETRY_WAKE);
            if current
                .as_ref()
                .is_some_and(|wake| wake.token == wake_guard.token)
            {
                *current = None;
                true
            } else {
                false
            }
        };
        drop(wake_guard);
        if wake {
            schedule_sync_outbox_drain();
        }
    });
}

fn try_claim_sync_outbox_drain_schedule() -> Option<SyncOutboxDrainScheduleGuard> {
    let owner = next_sync_outbox_owner();
    SYNC_OUTBOX_DRAIN_OWNER
        .compare_exchange(0, owner, Ordering::AcqRel, Ordering::Acquire)
        .ok()
        .map(|_| SyncOutboxDrainScheduleGuard { owner })
}

fn next_sync_outbox_owner() -> u64 {
    loop {
        let candidate = SYNC_OUTBOX_NEXT_DRAIN_OWNER.fetch_add(1, Ordering::Relaxed);
        if candidate != 0 {
            return candidate;
        }
    }
}

#[cfg(test)]
fn release_sync_outbox_drain_schedule() {
    SYNC_OUTBOX_DRAIN_OWNER.store(0, Ordering::Release);
}

fn claim_sync_outbox_retry_wake_deadline(deadline: u64) -> Option<SyncOutboxRetryWakeGuard> {
    let mut current = recover_mutex_lock(&SYNC_OUTBOX_RETRY_WAKE);
    if current
        .as_ref()
        .is_some_and(|wake| wake.deadline <= deadline)
    {
        return None;
    }
    let token = next_sync_outbox_owner();
    *current = Some(SyncOutboxRetryWake { deadline, token });
    Some(SyncOutboxRetryWakeGuard { token })
}

#[cfg(test)]
fn release_sync_outbox_retry_wake_schedule() {
    *recover_mutex_lock(&SYNC_OUTBOX_RETRY_WAKE) = None;
}

fn next_sync_outbox_drain_delay(status: &SyncOutboxStatus) -> Option<Duration> {
    if status.claimable > 0 {
        return Some(Duration::ZERO);
    }
    let retry_at = status.next_retry_after_unix_ms?;
    let now = unix_ms()?;
    Some(Duration::from_millis(retry_at.saturating_sub(now)))
}

/// Parse a boolean preference value. Accepts "true"/"1"/"yes"/"on" as true,
/// "false"/"0"/"no"/"off" as false, anything else returns the default.
fn parse_bool_pref(value: &str, default: bool) -> bool {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => true,
        "false" | "0" | "no" | "off" => false,
        _ => default,
    }
}

/// Resolve the astra server base URL. Returns `None` when no server
/// is configured (offline mode). Native auth owns its endpoint; legacy profiles
/// retain `ASTRA_API_URL` selection.
fn resolve_cloud_base() -> Option<String> {
    // The Runner endpoint accepts model turns, not preference or outbox
    // requests. Never substitute the terminal credential or a saved login.
    if crate::cli::runner_terminal_auth::active().is_some() {
        return None;
    }
    session_runtime::resolve_cloud_base()
}

/// Check whether the cloud preference endpoint is reachable.
/// Best-effort: returns `cloud_reachable: false` when cloud is
/// unconfigured or unreachable.
pub(crate) async fn try_cloud_pull(profile_name: &str) -> CloudPullResult {
    let Some(cloud_base) = resolve_cloud_base() else {
        return CloudPullResult {
            cloud_reachable: false,
        };
    };
    let token = session_runtime::current_access_token(Some(profile_name));
    let cloud_reachable =
        crate::cli::preferences_client::probe_cloud_reachable(&cloud_base, token.as_deref()).await;
    CloudPullResult { cloud_reachable }
}

/// Pull user preferences from cloud at session start.
/// Merges cloud preferences into local state (cloud-wins). Returns
/// keys merged (for journal audit).
pub(crate) async fn try_cloud_pull_preferences(state: &mut SessionState) -> Vec<String> {
    let Some(cloud_base) = resolve_cloud_base() else {
        return Vec::new();
    };
    // Best-effort: pick token from whichever profile the session
    // currently holds. Empty token still works for local dev
    // servers without auth; the server's auth_service decides.
    let token = session_runtime::current_access_token(None);
    let prefs =
        match crate::cli::preferences_client::pull_all_preferences(&cloud_base, token.as_deref())
            .await
        {
            Ok(prefs) => prefs,
            Err(e) => {
                tracing::warn!(
                    target: "astra_cli::cloud_sync",
                    error = %e,
                    "preference pull skipped"
                );
                return Vec::new();
            }
        };
    apply_cloud_preferences(state, &prefs)
}

fn apply_cloud_preferences(state: &mut SessionState, prefs: &[(String, String)]) -> Vec<String> {
    let keys: Vec<String> = prefs.iter().map(|(k, _)| k.clone()).collect();
    for (key, value) in prefs {
        match key.as_str() {
            pref_keys::EXPLAIN_MODE => {
                state.explain = match value.as_str() {
                    "on" => ExplainMode::On,
                    "verbose" => ExplainMode::Verbose,
                    _ => ExplainMode::Off,
                };
            }
            pref_keys::BLOCKED_TOOLS => {
                if let Ok(tools) = serde_json::from_str::<Vec<String>>(value) {
                    let existing: std::collections::HashSet<String> = state
                        .tool_health_entries
                        .iter()
                        .map(|e| e.name.clone())
                        .collect();
                    for tool_name in tools {
                        if !existing.contains(&tool_name) {
                            state.tool_health_entries.push(ToolHealthEntry {
                                name: tool_name,
                                total_calls: 0,
                                total_failures: 0,
                                input_validation_failures: 0,
                                failure_rate: 0.0,
                                last_updated_epoch: 0,
                                recent_outcomes: vec![],
                            });
                        }
                    }
                }
            }
            pref_keys::NOTIFICATIONS_ENABLED => {
                state.notifications_enabled = parse_bool_pref(value, true);
            }
            pref_keys::NOTIFICATION_METHOD => match value.parse() {
                Ok(method) => state.notification_method = method,
                Err(err) => tracing::warn!(
                    value = %value,
                    error = %err,
                    "ignoring invalid notification_method preference"
                ),
            },
            pref_keys::NOTIFICATION_THRESHOLD_SECS => {
                if let Ok(n) = value.parse::<u64>() {
                    state.notification_threshold_secs = n;
                }
            }
            _ => {}
        }
    }
    // Status is recorded in the journal (`append_cloud_pull_sync_journal`)
    // and reflected in `/state` / `/account`. We intentionally do not
    // write to stderr here: this path runs after `/login` while the
    // TUI owns the terminal, and a stray "✓ Pulled N preferences"
    // line would scribble across the rendered viewport.
    keys
}

#[cfg(test)]
pub(crate) async fn try_drain_sync_outbox(limit: usize) -> SyncOutboxDrainReport {
    let auth_snapshot = crate::cli::cli_config::cli_utils::cli_owner_auth_snapshot();
    try_drain_sync_outbox_for_snapshot(limit, &auth_snapshot).await
}

// The caller holds the credential lock; reaching the replacement watcher proves
// this drain read its backlog and is suspended in credential acquisition.
#[cfg(test)]
pub(crate) async fn start_drain_waiting_for_token(
    snapshot: crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot,
) -> tokio::task::JoinHandle<SyncOutboxDrainReport> {
    let readers = SYNC_OUTBOX_CLOUD_ACCESS.receiver_count();
    let slow = tokio::spawn(async move { try_drain_sync_outbox_for_snapshot(10, &snapshot).await });
    tokio::time::timeout(Duration::from_secs(3), async {
        while SYNC_OUTBOX_CLOUD_ACCESS.receiver_count() <= readers {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("drain must be waiting for its credential");
    slow
}

async fn try_drain_sync_outbox_for_snapshot(
    limit: usize,
    auth_snapshot: &crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot,
) -> SyncOutboxDrainReport {
    let owner = &auth_snapshot.owner_scope;
    let mut observed = SYNC_OUTBOX_NOTICES.observed(owner);
    let report = drain_sync_outbox_for_snapshot(limit, auth_snapshot, &mut observed).await;
    if report.cloud_configured || report.terminal > 0 {
        SYNC_OUTBOX_NOTICES.publish_delivery(auth_snapshot, observed.as_ref(), &report);
    }
    report
}

async fn drain_sync_outbox_for_snapshot(
    limit: usize,
    auth_snapshot: &crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot,
    observed: &mut Option<SyncNoticeSnapshot>,
) -> SyncOutboxDrainReport {
    if auth_snapshot.native_binding.is_none() && crate::cli::native_auth::active().is_some() {
        return SyncOutboxDrainReport {
            cloud_configured: true,
            blocker: Some(SyncOutboxDrainBlocker::MissingAccessToken),
            ..Default::default()
        };
    }
    let Some(cloud_base) = auth_snapshot
        .native_binding
        .as_ref()
        .map(|binding| binding.endpoint().to_owned())
        .or_else(resolve_cloud_base)
    else {
        return SyncOutboxDrainReport::default();
    };
    let mut report = SyncOutboxDrainReport {
        cloud_configured: true,
        ..Default::default()
    };
    if sync_cloud_access_is_blocked(auth_snapshot) {
        report.blocker = Some(SyncOutboxDrainBlocker::CloudAccessRequired);
        return report;
    }
    let store = match SyncOutboxStore::for_owner(&auth_snapshot.owner_scope) {
        Ok(store) => store,
        Err(error) => {
            report.blocker = Some(SyncOutboxDrainBlocker::LocalOutboxRead);
            tracing::warn!(
                target: "astra_cli::cloud_sync",
                ?error,
                owner_id = auth_snapshot.owner_scope.id(),
                "sync outbox drain skipped because its owner scope is invalid"
            );
            return report;
        }
    };
    let pending_read = match read_delivery_status(store.clone(), auth_snapshot).await {
        Ok((status, order)) => {
            report.observe_status(&status);
            if report.remaining_ready == 0 {
                return report;
            }
            // The final read supplies recovery evidence after claims and settlement.
            report.retry_clear = false;
            order
        }
        Err(error) => {
            report.blocker = Some(SyncOutboxDrainBlocker::LocalOutboxRead);
            tracing::warn!(
                target: "astra_cli::cloud_sync",
                ?error,
                "sync outbox drain skipped because local outbox status is unreadable"
            );
            return report;
        }
    };
    let token = sync_access_token(auth_snapshot, pending_read).await;
    let Some(token) = token else {
        if auth_snapshot.is_current() {
            report.blocker = Some(SyncOutboxDrainBlocker::MissingAccessToken);
            tracing::debug!(
                target: "astra_cli::cloud_sync",
                "sync outbox drain skipped because no access token is available"
            );
        }
        return report;
    };
    if !auth_snapshot.is_current() {
        return report;
    }
    let client = match astra_thin_client::ThinClient::new(&cloud_base, Some(token.clone())) {
        Ok(client) => match &auth_snapshot.native_binding {
            Some(binding) => client.with_bearer_provider(binding.clone()),
            None => client,
        },
        Err(error) => {
            report.blocker = Some(SyncOutboxDrainBlocker::InvalidCloudBaseUrl);
            tracing::warn!(
                target: "astra_cli::cloud_sync",
                ?error,
                "sync outbox drain skipped because cloud base URL is invalid"
            );
            return report;
        }
    };
    let records = match run_sync_outbox_io(store.clone(), move |store| {
        store.claim_ready_records(limit, SYNC_OUTBOX_DRAIN_SERIALIZED_BYTE_BUDGET)
    })
    .await
    {
        Ok(records) => records,
        Err(error) => {
            report.blocker = Some(SyncOutboxDrainBlocker::LocalOutboxRead);
            tracing::warn!(
                target: "astra_cli::cloud_sync",
                ?error,
                "sync outbox drain skipped because local outbox is unreadable"
            );
            return report;
        }
    };
    report.attempted = report
        .attempted
        .saturating_add(records.len().min(u32::MAX as usize) as u32);
    let (settlements, cloud_access_required, service_retry_after) =
        deliver_sync_outbox_records_within(
            &client,
            &token,
            records,
            Instant::now() + SYNC_OUTBOX_DELIVERY_DEADLINE,
            Some(auth_snapshot),
        )
        .await;
    if !settlements.is_empty() {
        let attempted_settlements = settlements.len();
        let settlement_result = run_sync_outbox_io(store.clone(), move |store| {
            store.settle_delivery_batch(&settlements, service_retry_after)
        })
        .await;
        record_settlement_result(&mut report, attempted_settlements, settlement_result);
    }
    if cloud_access_required {
        block_sync_cloud_access(auth_snapshot);
        report
            .blocker
            .get_or_insert(SyncOutboxDrainBlocker::CloudAccessRequired);
    }
    if !auth_snapshot.is_current() {
        return report;
    }
    report.status_read = false;
    *observed = SYNC_OUTBOX_NOTICES.observed(&auth_snapshot.owner_scope);
    match read_delivery_status(store, auth_snapshot).await {
        Ok((status, _)) => report.observe_status(&status),
        Err(error) => {
            report
                .blocker
                .get_or_insert(SyncOutboxDrainBlocker::LocalStatusRead);
            tracing::warn!(
                target: "astra_cli::cloud_sync",
                ?error,
                "failed to read sync outbox status after drain"
            );
        }
    }
    report
}

struct SyncOutboxDeliveryBatch {
    records: Vec<SyncOutboxRecord>,
    request: SyncOutboxEventBatch,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SyncOutboxReconciliation {
    Confirmed,
    /// The cloud stores this event_id with a different payload. No retry can
    /// resolve that, so the record must become terminal.
    Conflict,
    Missing,
}

struct SyncOutboxRetryableFailure {
    error: String,
    retry_after: Option<Duration>,
    cloud_access_required: bool,
}

#[derive(Default)]
struct SyncOutboxDeliveryControl {
    access_blocked: AtomicBool,
    retry_delay_ms: AtomicU64,
    unresolved_sessions: AtomicUsize,
}

/// One HTTP batch attempt: per-record verdicts, a missing session, a size or
/// request rejection, or an unknown commit outcome.
enum SyncOutboxBatchAttempt {
    Verdicts(SyncOutboxBatchResponse),
    SessionUnavailable,
    PayloadTooLarge(String),
    RequestRetryable {
        failure: SyncOutboxRetryableFailure,
        service_wide: bool,
    },
    RequestFailed {
        error: String,
        pause_delivery: bool,
        retry_after: Option<Duration>,
    },
}

async fn attempt_sync_outbox_batch(
    client: &astra_thin_client::ThinClient,
    token: &str,
    request: &SyncOutboxEventBatch,
) -> SyncOutboxBatchAttempt {
    match tokio::time::timeout(
        SYNC_OUTBOX_RECORD_DELIVERY_TIMEOUT,
        client.post_sync_outbox_events_json(Some(token), request),
    )
    .await
    {
        Ok(Ok(response)) if response.schema_version == SYNC_OUTBOX_BATCH_SCHEMA_VERSION => {
            SyncOutboxBatchAttempt::Verdicts(response)
        }
        Ok(Ok(response)) => SyncOutboxBatchAttempt::RequestFailed {
            error: format!(
                "cloud returned an unsupported sync batch response version: {}",
                response.schema_version
            ),
            pause_delivery: true,
            retry_after: None,
        },
        Ok(Err(astra_thin_client::ThinClientError::Api { status, body }))
            if status.as_u16() == 409
                && sync_outbox_error_code(&body).as_deref()
                    == Some(SYNC_OUTBOX_SESSION_UNAVAILABLE_ERROR_CODE) =>
        {
            SyncOutboxBatchAttempt::SessionUnavailable
        }
        Ok(Err(astra_thin_client::ThinClientError::Api { status, body }))
            if sync_outbox_cloud_access_required(status) =>
        {
            SyncOutboxBatchAttempt::RequestRetryable {
                failure: SyncOutboxRetryableFailure {
                    error: format!("cloud rejected sync batch with HTTP {status}: {body}"),
                    retry_after: Some(Duration::ZERO),
                    cloud_access_required: true,
                },
                service_wide: true,
            }
        }
        Ok(Err(astra_thin_client::ThinClientError::SyncOutboxBackpressure {
            status,
            body,
            retry_after_seconds,
        })) => {
            let error = format!("cloud rejected sync batch with HTTP {status}: {body}");
            let retry_after = retry_after_seconds.map(Duration::from_secs);
            if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
                SyncOutboxBatchAttempt::RequestRetryable {
                    failure: SyncOutboxRetryableFailure {
                        error,
                        retry_after,
                        cloud_access_required: false,
                    },
                    service_wide: true,
                }
            } else {
                // A server error may follow a committed write, so confirm it first.
                SyncOutboxBatchAttempt::RequestFailed {
                    error,
                    retry_after,
                    pause_delivery: true,
                }
            }
        }
        Ok(Err(astra_thin_client::ThinClientError::Api { status, body }))
            if status == reqwest::StatusCode::PAYLOAD_TOO_LARGE =>
        {
            SyncOutboxBatchAttempt::PayloadTooLarge(format!(
                "cloud rejected sync batch with HTTP {status}: {body}"
            ))
        }
        // A request-level error is not an authoritative verdict on its records.
        // A route or deployment can be repaired without losing local work.
        Ok(Err(astra_thin_client::ThinClientError::Api { status, body }))
            if status.is_client_error() && status.as_u16() != 409 =>
        {
            SyncOutboxBatchAttempt::RequestRetryable {
                failure: SyncOutboxRetryableFailure {
                    error: format!("cloud rejected sync batch with HTTP {status}: {body}"),
                    retry_after: Some(SYNC_OUTBOX_SERVICE_RETRY_DELAY * 2),
                    cloud_access_required: false,
                },
                service_wide: false,
            }
        }
        Ok(Err(error)) => {
            let pause_delivery = error.is_transport()
                || matches!(&error,
                astra_thin_client::ThinClientError::Api { status, .. } if status.is_server_error());
            SyncOutboxBatchAttempt::RequestFailed {
                error: error.to_string(),
                pause_delivery,
                retry_after: None,
            }
        }
        Err(_) => SyncOutboxBatchAttempt::RequestFailed {
            error: format!(
                "cloud event batch delivery timed out after {}ms",
                SYNC_OUTBOX_RECORD_DELIVERY_TIMEOUT.as_millis()
            ),
            pause_delivery: true,
            retry_after: None,
        },
    }
}

fn sync_outbox_cloud_access_required(status: reqwest::StatusCode) -> bool {
    matches!(
        status,
        reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN
    )
}

fn sync_outbox_error_code(body: &str) -> Option<String> {
    serde_json::from_str::<astra_core::ErrorResponse>(body)
        .ok()
        .and_then(|response| response.error_code)
}

#[cfg(test)]
async fn deliver_sync_outbox_records(
    client: &astra_thin_client::ThinClient,
    token: &str,
    records: Vec<SyncOutboxRecord>,
) -> (Vec<SyncOutboxDeliverySettlement>, bool) {
    let (settlements, access_required, _) = deliver_sync_outbox_records_within(
        client,
        token,
        records,
        Instant::now() + SYNC_OUTBOX_DELIVERY_DEADLINE,
        None,
    )
    .await;
    (settlements, access_required)
}

/// Delivers sessions concurrently within a fixed bound. Batches of one session
/// stay ordered, and no request starts after `deadline`, so a slow session
/// cannot make the whole drain outlive the outbox in-flight lease.
async fn deliver_sync_outbox_records_within(
    client: &astra_thin_client::ThinClient,
    token: &str,
    records: Vec<SyncOutboxRecord>,
    deadline: Instant,
    auth_snapshot: Option<&crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot>,
) -> (Vec<SyncOutboxDeliverySettlement>, bool, Option<Duration>) {
    let control = SyncOutboxDeliveryControl::default();
    let outcomes = futures_util::stream::iter(
        sync_outbox_session_batches(records, SYNC_OUTBOX_BATCH_BODY_LIMIT_BYTES).map(|batches| {
            let control = &control;
            async move {
                if auth_snapshot.is_some_and(|snapshot| !snapshot.is_current()) {
                    return (
                        deferred_settlements_with_policy(
                            batches.into_remaining(),
                            SYNC_OUTBOX_OWNER_REPLACED_ERROR,
                            Some(Duration::ZERO),
                        )
                        .collect(),
                        false,
                    );
                }
                let retry_ms = control.retry_delay_ms.load(Ordering::Acquire);
                if control.access_blocked.load(Ordering::Acquire) || retry_ms > 0 {
                    let access_required = control.access_blocked.load(Ordering::Acquire);
                    return (
                        deferred_settlements_with_policy(
                            batches.into_remaining(),
                            if access_required {
                                "cloud access was rejected"
                            } else {
                                "cloud requested a delivery pause"
                            },
                            Some(Duration::from_millis(retry_ms)),
                        )
                        .collect(),
                        access_required,
                    );
                }
                deliver_sync_outbox_session(
                    client,
                    token,
                    batches,
                    deadline,
                    auth_snapshot,
                    control,
                )
                .await
            }
        }),
    )
    .buffer_unordered(SYNC_OUTBOX_MAX_CONCURRENT_SESSIONS)
    .collect::<Vec<_>>()
    .await;
    let mut settlements = Vec::new();
    let mut cloud_access_required = false;
    for (batch_settlements, blocked) in outcomes {
        settlements.extend(batch_settlements);
        cloud_access_required |= blocked;
    }
    let retry_ms = control.retry_delay_ms.load(Ordering::Acquire);
    (
        settlements,
        cloud_access_required,
        (retry_ms > 0).then(|| Duration::from_millis(retry_ms)),
    )
}

fn pause_service_delivery(retry_delay_ms: &AtomicU64, delay: Option<Duration>) {
    let millis = delay
        .unwrap_or(SYNC_OUTBOX_SERVICE_RETRY_DELAY)
        .as_millis()
        .min(u128::from(u64::MAX)) as u64;
    retry_delay_ms.fetch_max(millis.max(1), Ordering::AcqRel);
}

async fn sync_access_token(
    snapshot: &crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot,
    pending_read: u64,
) -> Option<String> {
    tokio::select! {
        biased;
        token = async {
            if let Some(binding) = &snapshot.native_binding {
                binding.access_token().await.ok()
            } else {
                snapshot.access_token().await
            }
        } => {
            if token.is_some() {
                recover_sync_cloud_access(snapshot, None);
            } else {
                set_sync_cloud_access_blocker(snapshot, Some(pending_read));
            }
            token
        },
        () = wait_for_sync_owner_replacement(Some(snapshot)) => None,
    }
}

async fn wait_for_sync_owner_replacement(
    snapshot: Option<&crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot>,
) {
    let Some(snapshot) = snapshot else {
        std::future::pending::<()>().await;
        return;
    };
    let mut changes = subscribe_sync_cloud_access();
    while snapshot.is_current() {
        if changes.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

async fn deliver_sync_outbox_session(
    client: &astra_thin_client::ThinClient,
    token: &str,
    mut batches: SyncOutboxSessionBatches,
    deadline: Instant,
    auth_snapshot: Option<&crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot>,
    control: &SyncOutboxDeliveryControl,
) -> (Vec<SyncOutboxDeliverySettlement>, bool) {
    let mut settlements = Vec::new();
    let mut remaining_error = SYNC_OUTBOX_DEADLINE_ERROR;
    let mut cloud_access_required = false;
    let mut owner_replaced = false;
    let owner_replacement = wait_for_sync_owner_replacement(auth_snapshot);
    tokio::pin!(owner_replacement);
    for batch in batches.by_ref() {
        let retry_ms = control.retry_delay_ms.load(Ordering::Acquire);
        if control.access_blocked.load(Ordering::Acquire) || retry_ms > 0 {
            cloud_access_required = control.access_blocked.load(Ordering::Acquire);
            settlements.extend(deferred_settlements_with_policy(
                batch.records.into_iter(),
                "cloud delivery is paused",
                Some(Duration::from_millis(retry_ms)),
            ));
            remaining_error = "cloud delivery is paused";
            break;
        }
        if auth_snapshot.is_some_and(|snapshot| !snapshot.is_current()) {
            settlements.extend(deferred_settlements_with_policy(
                batch.records.into_iter(),
                SYNC_OUTBOX_OWNER_REPLACED_ERROR,
                Some(Duration::ZERO),
            ));
            owner_replaced = true;
            remaining_error = SYNC_OUTBOX_OWNER_REPLACED_ERROR;
            break;
        }
        if Instant::now() >= deadline {
            settlements.extend(deferred_settlements(
                batch.records.into_iter(),
                SYNC_OUTBOX_DEADLINE_ERROR,
            ));
            break;
        }
        let previous_len = settlements.len();
        let batch_ids = batch
            .records
            .iter()
            .map(|record| record.record_id.clone())
            .collect::<Vec<_>>();
        cloud_access_required = tokio::select! {
            biased;
            blocked = deliver_sync_outbox_batch_records(client, token, batch, &mut settlements, deadline, control) => blocked,
            () = &mut owner_replacement => {
                settlements.extend(batch_ids.into_iter().map(|record_id| SyncOutboxDeliverySettlement::Deferred {
                    record_id,
                    error: SYNC_OUTBOX_OWNER_REPLACED_ERROR.to_string(),
                    retry_after: Some(Duration::ZERO),
                }));
                owner_replaced = true;
                remaining_error = SYNC_OUTBOX_OWNER_REPLACED_ERROR;
                break;
            }
        };
        if settlements[previous_len..]
            .iter()
            .any(|result| matches!(result, SyncOutboxDeliverySettlement::Deferred { .. }))
        {
            remaining_error = "an earlier batch for this session is still pending";
            break;
        }
    }
    settlements.extend(deferred_settlements_with_policy(
        batches.into_remaining(),
        remaining_error,
        if owner_replaced || cloud_access_required {
            Some(Duration::ZERO)
        } else {
            let retry_ms = control.retry_delay_ms.load(Ordering::Acquire);
            (retry_ms > 0).then(|| Duration::from_millis(retry_ms))
        },
    ));
    (settlements, cloud_access_required)
}

/// Settles one batch. Only unknown commit outcomes need reconciliation; request
/// rejections preserve records, and size rejections split the batch in order.
async fn deliver_sync_outbox_batch_records(
    client: &astra_thin_client::ThinClient,
    token: &str,
    SyncOutboxDeliveryBatch { records, request }: SyncOutboxDeliveryBatch,
    settlements: &mut Vec<SyncOutboxDeliverySettlement>,
    deadline: Instant,
    control: &SyncOutboxDeliveryControl,
) -> bool {
    let mut pending = VecDeque::from([SyncOutboxDeliveryBatch { records, request }]);
    while let Some(SyncOutboxDeliveryBatch { records, request }) = pending.pop_front() {
        let retry_ms = control.retry_delay_ms.load(Ordering::Acquire);
        if control.access_blocked.load(Ordering::Acquire) || retry_ms > 0 {
            let access_required = control.access_blocked.load(Ordering::Acquire);
            settlements.extend(deferred_settlements_with_policy(
                records.into_iter(),
                "cloud delivery is paused",
                Some(Duration::from_millis(retry_ms)),
            ));
            for batch in pending {
                settlements.extend(deferred_settlements_with_policy(
                    batch.records.into_iter(),
                    "cloud delivery is paused",
                    Some(Duration::from_millis(retry_ms)),
                ));
            }
            return access_required;
        }
        if Instant::now() >= deadline {
            settlements.extend(deferred_settlements(
                records.into_iter(),
                SYNC_OUTBOX_DEADLINE_ERROR,
            ));
            break;
        }
        // The builder admits an oversized singleton so the record is never lost.
        // It can never fit the server body limit, so settle it here instead of
        // sending a request that is guaranteed to fail.
        if records.len() == 1
            && serde_json::to_vec(&request)
                .is_ok_and(|body| body.len() > SYNC_OUTBOX_BATCH_BODY_LIMIT_BYTES)
        {
            settlements.push(SyncOutboxDeliverySettlement::Rejected {
            record_id: records[0].record_id.clone(),
            error: format!(
                "record exceeds the {SYNC_OUTBOX_BATCH_BODY_LIMIT_BYTES} byte sync batch body limit"
            ),
        });
            continue;
        }
        let previous_len = settlements.len();
        match attempt_sync_outbox_batch(client, token, &request).await {
            SyncOutboxBatchAttempt::Verdicts(response) => {
                settle_sync_outbox_verdicts(records, response, settlements);
            }
            SyncOutboxBatchAttempt::SessionUnavailable => {
                settlements.extend(records.into_iter().map(|record| {
                    SyncOutboxDeliverySettlement::Rejected {
                        record_id: record.record_id,
                        error: "cloud session is unavailable for event ingestion".to_string(),
                    }
                }));
            }
            SyncOutboxBatchAttempt::PayloadTooLarge(error) => {
                if records.len() == 1 {
                    settlements.extend(deferred_settlements(records.into_iter(), &error));
                    break;
                }
                let mid = records.len() / 2;
                let mut left_records = records;
                let right_records = left_records.split_off(mid);
                let mut left_events = request.events;
                let right_events = left_events.split_off(mid);
                pending.push_front(SyncOutboxDeliveryBatch {
                    records: right_records,
                    request: SyncOutboxEventBatch::new(right_events),
                });
                pending.push_front(SyncOutboxDeliveryBatch {
                    records: left_records,
                    request: SyncOutboxEventBatch::new(left_events),
                });
            }
            SyncOutboxBatchAttempt::RequestRetryable {
                failure,
                service_wide,
            } => {
                if failure.cloud_access_required {
                    control.access_blocked.store(true, Ordering::Release);
                } else if service_wide {
                    pause_service_delivery(&control.retry_delay_ms, failure.retry_after);
                } else if control.unresolved_sessions.fetch_add(1, Ordering::AcqRel) + 1
                    >= SYNC_OUTBOX_MAX_CONCURRENT_SESSIONS
                {
                    pause_service_delivery(&control.retry_delay_ms, None);
                }
                settlements.extend(deferred_settlements_with_policy(
                    records.into_iter(),
                    &failure.error,
                    failure.retry_after,
                ));
                for batch in pending {
                    settlements.extend(deferred_settlements_with_policy(
                        batch.records.into_iter(),
                        &failure.error,
                        failure.retry_after,
                    ));
                }
                return failure.cloud_access_required;
            }
            SyncOutboxBatchAttempt::RequestFailed {
                error,
                pause_delivery,
                retry_after,
            } => {
                if Instant::now() >= deadline {
                    settlements.extend(deferred_settlements(
                        records.into_iter(),
                        SYNC_OUTBOX_DEADLINE_ERROR,
                    ));
                    if pause_delivery {
                        pause_service_delivery(&control.retry_delay_ms, retry_after);
                    }
                    break;
                }
                let previous_len = settlements.len();
                let access = settle_sync_outbox_reconciliation(
                    client,
                    token,
                    records,
                    error,
                    settlements,
                    if pause_delivery {
                        Some(SYNC_OUTBOX_SERVICE_RETRY_DELAY * 2)
                    } else {
                        None
                    },
                    control,
                )
                .await;
                let unresolved = settlements[previous_len..]
                    .iter()
                    .any(|result| matches!(result, SyncOutboxDeliverySettlement::Deferred { .. }));
                // A lost response that reconciles successfully is not an outage.
                if pause_delivery && retry_after.is_some() {
                    pause_service_delivery(&control.retry_delay_ms, retry_after);
                } else if pause_delivery
                    && unresolved
                    && !access
                    && control.unresolved_sessions.fetch_add(1, Ordering::AcqRel) + 1
                        >= SYNC_OUTBOX_MAX_CONCURRENT_SESSIONS
                {
                    pause_service_delivery(&control.retry_delay_ms, None);
                }
                if access || unresolved {
                    for batch in pending {
                        settlements.extend(deferred_settlements(
                            batch.records.into_iter(),
                            "an earlier batch for this session is still pending",
                        ));
                    }
                    return access;
                }
            }
        }
        if settlements[previous_len..]
            .iter()
            .any(|result| matches!(result, SyncOutboxDeliverySettlement::Deferred { .. }))
        {
            break;
        }
    }
    for batch in pending {
        settlements.extend(deferred_settlements(
            batch.records.into_iter(),
            "an earlier batch for this session is still pending",
        ));
    }
    false
}

/// Per-record verdicts are authoritative: accepted records are acked and
/// rejected records terminate, so one bad record never charges its siblings.
fn settle_sync_outbox_verdicts(
    records: Vec<SyncOutboxRecord>,
    response: SyncOutboxBatchResponse,
    settlements: &mut Vec<SyncOutboxDeliverySettlement>,
) {
    let expected = records
        .iter()
        .map(|record| record.record_id.as_str())
        .collect::<BTreeSet<_>>();
    let mut acks = BTreeMap::new();
    let mut rejections = BTreeMap::new();
    let usable = response.acks.iter().all(|ack| {
        expected.contains(ack.record_id.as_str())
            && acks.insert(ack.record_id.clone(), ack).is_none()
    }) && response.rejections.iter().all(|rejection| {
        expected.contains(rejection.record_id.as_str())
            && !acks.contains_key(&rejection.record_id)
            && rejections
                .insert(rejection.record_id.clone(), rejection)
                .is_none()
    });
    if !usable {
        settlements.extend(deferred_settlements(
            records.into_iter(),
            "cloud returned an uncorrelated sync batch verdict",
        ));
        return;
    }
    for record in records {
        if let Some(ack) = acks.get(&record.record_id) {
            if ack.matches(&record.record_id, &record.payload_hash) {
                settlements.push(SyncOutboxDeliverySettlement::Ack {
                    record_id: record.record_id,
                    payload_hash: record.payload_hash,
                });
            } else {
                settlements.push(SyncOutboxDeliverySettlement::Rejected {
                    record_id: record.record_id,
                    error: "cloud acknowledged a different payload for this record".to_string(),
                });
            }
        } else if let Some(rejection) = rejections.get(&record.record_id) {
            settlements.push(SyncOutboxDeliverySettlement::Rejected {
                record_id: record.record_id,
                error: format!("{}: {}", rejection.error_code, rejection.detail),
            });
        } else {
            settlements.push(SyncOutboxDeliverySettlement::Deferred {
                record_id: record.record_id,
                error: "cloud accepted the batch without a verdict for this record".to_string(),
                retry_after: None,
            });
        }
    }
}

/// A request-level failure has an unknown commit outcome. One read-only batch
/// reconciliation settles every record without re-posting healthy siblings.
async fn settle_sync_outbox_reconciliation(
    client: &astra_thin_client::ThinClient,
    token: &str,
    records: Vec<SyncOutboxRecord>,
    delivery_error: String,
    settlements: &mut Vec<SyncOutboxDeliverySettlement>,
    unresolved_retry_after: Option<Duration>,
    control: &SyncOutboxDeliveryControl,
) -> bool {
    let reconciliations = match reconcile_sync_outbox_deliveries(client, token, &records).await {
        Ok(reconciliations) => reconciliations,
        Err(failure) => {
            if failure.cloud_access_required {
                control.access_blocked.store(true, Ordering::Release);
            } else {
                pause_service_delivery(&control.retry_delay_ms, failure.retry_after);
            }
            let error = format!("{delivery_error}; {}", failure.error);
            settlements.extend(deferred_settlements_with_policy(
                records.into_iter(),
                &error,
                failure.retry_after,
            ));
            return failure.cloud_access_required;
        }
    };
    for (record, reconciliation) in records.into_iter().zip(reconciliations) {
        match reconciliation {
            SyncOutboxReconciliation::Confirmed => {
                settlements.push(SyncOutboxDeliverySettlement::Ack {
                    record_id: record.record_id,
                    payload_hash: record.payload_hash,
                });
            }
            SyncOutboxReconciliation::Conflict => {
                let error = format!(
                    "cloud stores {} with a different payload; retry cannot reconcile it",
                    record.record_id
                );
                settlements.push(SyncOutboxDeliverySettlement::Rejected {
                    record_id: record.record_id,
                    error,
                });
            }
            SyncOutboxReconciliation::Missing => {
                settlements.push(SyncOutboxDeliverySettlement::Deferred {
                    record_id: record.record_id,
                    error: delivery_error.clone(),
                    retry_after: unresolved_retry_after,
                });
            }
        }
    }
    false
}

/// Records skipped for time remain pending for a later drain.
fn deferred_settlements(
    records: impl Iterator<Item = SyncOutboxRecord>,
    error: &str,
) -> impl Iterator<Item = SyncOutboxDeliverySettlement> {
    deferred_settlements_with_policy(records, error, None)
}

fn deferred_settlements_with_policy(
    records: impl Iterator<Item = SyncOutboxRecord>,
    error: &str,
    retry_after: Option<Duration>,
) -> impl Iterator<Item = SyncOutboxDeliverySettlement> {
    let error = error.to_string();
    records.map(move |record| SyncOutboxDeliverySettlement::Deferred {
        record_id: record.record_id,
        error: error.clone(),
        retry_after,
    })
}

/// Splits one drain into per-session units so sessions can be delivered
/// concurrently while each session keeps its event order.
fn sync_outbox_session_batches(
    records: Vec<SyncOutboxRecord>,
    byte_limit: usize,
) -> impl Iterator<Item = SyncOutboxSessionBatches> {
    let mut by_session = BTreeMap::<String, Vec<SyncOutboxRecord>>::new();
    for record in records {
        by_session
            .entry(record.session_id.clone())
            .or_default()
            .push(record);
    }
    let empty_batch_bytes = serde_json::to_vec(&SyncOutboxEventBatch::new(Vec::new()))
        .expect("sync outbox batch JSON must serialize")
        .len();
    by_session
        .into_values()
        .map(move |records| SyncOutboxSessionBatches {
            records: records.into_iter().peekable(),
            byte_limit,
            empty_batch_bytes,
        })
}

/// Builds one request at a time. Original outbox records remain bounded by the
/// drain limit, while derived event JSON is retained only for the active batch.
struct SyncOutboxSessionBatches {
    records: std::iter::Peekable<std::vec::IntoIter<SyncOutboxRecord>>,
    byte_limit: usize,
    empty_batch_bytes: usize,
}

impl SyncOutboxSessionBatches {
    fn into_remaining(self) -> impl Iterator<Item = SyncOutboxRecord> {
        self.records
    }
}

impl Iterator for SyncOutboxSessionBatches {
    type Item = SyncOutboxDeliveryBatch;

    fn next(&mut self) -> Option<Self::Item> {
        let mut records = Vec::with_capacity(MAX_SYNC_OUTBOX_BATCH_EVENTS);
        let mut events = Vec::with_capacity(MAX_SYNC_OUTBOX_BATCH_EVENTS);
        let mut encoded_bytes = self.empty_batch_bytes;
        while let Some(record) = self.records.peek() {
            let event = record.delivery_event();
            let event_bytes = astra_turn_types::json_serialized_len(&event)
                .expect("sync outbox event JSON must serialize")
                as usize;
            let additional_bytes = event_bytes + usize::from(!events.is_empty());
            if !events.is_empty()
                && (records.len() == MAX_SYNC_OUTBOX_BATCH_EVENTS
                    || encoded_bytes + additional_bytes > self.byte_limit)
            {
                break;
            }
            encoded_bytes += additional_bytes;
            records.push(self.records.next().expect("peeked sync outbox record"));
            events.push(event);
        }
        (!events.is_empty()).then(|| SyncOutboxDeliveryBatch {
            records,
            request: SyncOutboxEventBatch::new(events),
        })
    }
}

fn record_settlement_result(
    report: &mut SyncOutboxDrainReport,
    attempted_settlements: usize,
    result: std::io::Result<SyncOutboxSettlementReport>,
) {
    match result {
        Ok(settlement) => {
            report.acked += settlement.acked;
            report.failed += settlement.failed;
            report.terminal += settlement.missing.saturating_add(settlement.poisoned);
            if settlement.missing > 0 || settlement.poisoned > 0 {
                tracing::warn!(
                    target: "astra_cli::cloud_sync",
                    missing = settlement.missing,
                    poisoned = settlement.poisoned,
                    "sync outbox settlement produced non-retryable local outcomes"
                );
            }
        }
        Err(error) => {
            report.failed += attempted_settlements.min(u32::MAX as usize) as u32;
            report.blocker = Some(SyncOutboxDrainBlocker::LocalSettlementWrite);
            tracing::warn!(
                target: "astra_cli::cloud_sync",
                ?error,
                "failed to persist sync outbox delivery settlements"
            );
        }
    }
}

fn unix_ms() -> Option<u64> {
    match std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) {
        Ok(duration) => Some(duration.as_millis() as u64),
        Err(error) => {
            tracing::error!(
                ?error,
                "system clock is before UNIX epoch; skipping sync outbox scheduling"
            );
            None
        }
    }
}

/// Read-only reconciliation for a batch whose commit outcome is unknown.
/// An error means the response cannot be trusted; callers must defer, using the
/// server-directed delay when one was provided.
async fn reconcile_sync_outbox_deliveries(
    client: &astra_thin_client::ThinClient,
    token: &str,
    records: &[SyncOutboxRecord],
) -> Result<Vec<SyncOutboxReconciliation>, SyncOutboxRetryableFailure> {
    if records.is_empty() {
        return Ok(Vec::new());
    }
    let request = SyncOutboxReconcileRequest::new(
        records
            .iter()
            .map(|record| record.record_id.clone())
            .collect(),
    );
    let response = match tokio::time::timeout(
        SYNC_OUTBOX_RECORD_DELIVERY_TIMEOUT,
        client.reconcile_sync_outbox_events_json(Some(token), &request),
    )
    .await
    {
        Ok(Ok(response)) => response,
        Ok(Err(astra_thin_client::ThinClientError::Api { status, body }))
            if sync_outbox_cloud_access_required(status) =>
        {
            return Err(SyncOutboxRetryableFailure {
                error: format!("cloud rejected sync reconciliation with HTTP {status}: {body}"),
                retry_after: Some(Duration::ZERO),
                cloud_access_required: true,
            });
        }
        Ok(Err(astra_thin_client::ThinClientError::SyncOutboxBackpressure {
            status,
            body,
            retry_after_seconds,
        })) => {
            return Err(SyncOutboxRetryableFailure {
                error: format!("cloud rejected sync reconciliation with HTTP {status}: {body}"),
                retry_after: retry_after_seconds.map(Duration::from_secs),
                cloud_access_required: false,
            });
        }
        Ok(Err(error)) => {
            return Err(SyncOutboxRetryableFailure {
                error: format!("cloud reconciliation failed: {error}"),
                retry_after: None,
                cloud_access_required: false,
            });
        }
        Err(_) => {
            return Err(SyncOutboxRetryableFailure {
                error: "cloud reconciliation timed out".to_string(),
                retry_after: None,
                cloud_access_required: false,
            });
        }
    };
    let expected = records
        .iter()
        .map(|record| record.record_id.as_str())
        .collect::<BTreeSet<_>>();
    let mut seen = BTreeSet::new();
    if response.schema_version != SYNC_OUTBOX_BATCH_SCHEMA_VERSION
        || !response.rejections.is_empty()
        || response.acks.len() > records.len()
        || !response.acks.iter().all(|ack| {
            expected.contains(ack.record_id.as_str()) && seen.insert(ack.record_id.as_str())
        })
    {
        return Err(SyncOutboxRetryableFailure {
            error: "cloud returned an uncorrelated sync reconciliation response".to_string(),
            retry_after: None,
            cloud_access_required: false,
        });
    }
    Ok(records
        .iter()
        .map(|record| {
            match response
                .acks
                .iter()
                .find(|ack| ack.record_id == record.record_id)
            {
                Some(ack) if ack.matches(&record.record_id, &record.payload_hash) => {
                    SyncOutboxReconciliation::Confirmed
                }
                Some(_) => SyncOutboxReconciliation::Conflict,
                None => SyncOutboxReconciliation::Missing,
            }
        })
        .collect())
}

// ═══════════════════════════════════════════ Journal Helpers ═══════════════════════

/// When set to `1`, `session_startup` also journals a sync marker if MatrixOne was reachable but
/// returned no preferences (audit / connectivity proof).
pub(crate) const ASTRA_JOURNAL_CLOUD_EMPTY_ACK: &str = "ASTRA_JOURNAL_CLOUD_EMPTY_ACK";

pub(crate) fn cloud_pull_warrants_sync_marker(
    pull: &CloudPullResult,
    pref_keys: &[String],
) -> bool {
    pull.cloud_reachable && !pref_keys.is_empty()
}

fn cloud_pull_empty_ack_desired_for_source(source: &str) -> bool {
    if source == "post_login" {
        return true;
    }
    std::env::var(ASTRA_JOURNAL_CLOUD_EMPTY_ACK).ok().as_deref() == Some("1")
}

pub(crate) fn should_append_cloud_pull_journal(
    pull: &CloudPullResult,
    pref_keys: &[String],
    source: &str,
) -> bool {
    if !pull.cloud_reachable {
        return false;
    }
    if cloud_pull_warrants_sync_marker(pull, pref_keys) {
        return true;
    }
    cloud_pull_empty_ack_desired_for_source(source)
}

pub(crate) fn append_cloud_pull_sync_journal(
    state: &SessionState,
    profile: &str,
    source: &str,
    pull: &CloudPullResult,
    pref_keys: &[String],
) {
    let result = append_cloud_pull_sync_marker(state, profile, source, pull, pref_keys);
    if let Err(error) = &result {
        tracing::warn!(?error, "failed to append cloud pull journal marker");
    }
    if !matches!(result, Ok(None))
        && let Some(writer) = matching_session_journal(state)
    {
        // An append error can follow a complete write; let the projector
        // establish what is actually durable before enqueueing anything.
        schedule_journal_ingestion(writer);
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum LoginJournalError {
    #[error("marker append failed: {0}")]
    Append(std::io::Error),
    #[error("marker projection failed: {source}")]
    Projection {
        marker_end: u64,
        source: std::io::Error,
    },
}

pub(crate) fn append_cloud_pull_sync_journal_for_immediate_drain(
    state: &SessionState,
    profile: &str,
    source: &str,
    pull: &CloudPullResult,
    pref_keys: &[String],
) -> impl Future<Output = Result<bool, LoginJournalError>> + Send + 'static {
    let binding = matching_session_journal(state)
        .map(|writer| (writer.owner_scope().clone(), writer.session_id().to_owned()));
    let observed = binding
        .as_ref()
        .and_then(|(owner, _)| SYNC_OUTBOX_NOTICES.observed(owner));
    let append = append_cloud_pull_sync_marker(state, profile, source, pull, pref_keys);
    // Publish the durable replacement boundary before the immediate and background
    // projectors race. An append started before a newer failure cannot replace it.
    if let (Ok(Some(end)), Some((owner, id)), Some(observed)) = (&append, &binding, observed)
        && let Some(incident) = observed.state.failed_journals.get(id)
    {
        SYNC_OUTBOX_NOTICES.update_observed(owner, |state, generation| {
            if generation == observed.generation && state.failed_journals.get(id) == Some(incident)
            {
                state.journal_revision += 1;
                let replacement = JournalIncident {
                    marker_end: incident.marker_end.max(Some(*end)),
                    revision: state.journal_revision,
                    ..*incident
                };
                Arc::make_mut(&mut state.failed_journals).insert(id.clone(), replacement);
            }
        });
    }
    async move {
        let projection = if !matches!(append, Ok(None))
            && let Some((owner, session_id)) = &binding
        {
            reconcile_sync_outbox_journals_for_owner(owner, std::slice::from_ref(session_id))
                .await
                .into_iter()
                .next()
                .map(|(_, outcome)| outcome.map(|p| p.end))
                .unwrap_or_else(|| {
                    Err(std::io::Error::other(
                        "journal projection returned no outcome",
                    ))
                })
        } else {
            Ok(0)
        };
        if append.is_err()
            && let Err(error) = &projection
        {
            tracing::warn!(?error, "journal projection also failed after append error");
        }
        // An append error can follow a complete write. Reconcile what is
        // durable, but preserve the original uncertainty for the caller.
        let Some(marker_end) = append.map_err(LoginJournalError::Append)? else {
            return Ok(false);
        };
        let end =
            projection.map_err(|source| LoginJournalError::Projection { marker_end, source })?;
        if end < marker_end {
            return Err(LoginJournalError::Projection {
                marker_end,
                source: std::io::Error::other("journal cursor has not reached the login marker"),
            });
        }
        Ok(true)
    }
}

fn matching_session_journal(state: &SessionState) -> Option<&session_journal::JournalWriter> {
    let writer = state.journal.as_ref()?;
    (state.session_id.as_deref() == Some(writer.session_id())).then_some(writer)
}

fn append_cloud_pull_sync_marker(
    state: &SessionState,
    profile: &str,
    source: &str,
    pull: &CloudPullResult,
    pref_keys: &[String],
) -> std::io::Result<Option<u64>> {
    if !should_append_cloud_pull_journal(pull, pref_keys, source) {
        return Ok(None);
    }
    let Some(sid) = state.session_id.as_deref() else {
        return Ok(None);
    };
    let writer = matching_session_journal(state).ok_or_else(|| {
        std::io::Error::other("cloud pull marker has no matching session journal")
    })?;
    let reachable_empty_ack =
        pull.cloud_reachable && !cloud_pull_warrants_sync_marker(pull, pref_keys);
    let event = session_journal::JournalEvent::cloud_pull_sync_marker(
        Some(sid),
        profile,
        source,
        pref_keys,
        reachable_empty_ack,
    );
    writer.append_with_end_offset(&event).map(Some)
}

/// Re-sync preferences and queued edge events after authentication. Login is
/// still successful when sync is delayed, but the structured report makes the
/// partial outcome visible to every UI path.
#[cfg(test)]
pub(crate) async fn post_auth_cloud_resync(
    profile: Option<&str>,
    state: &mut SessionState,
) -> SyncOutboxDrainReport {
    post_auth_cloud_resync_with_wait(profile, state, SYNC_OUTBOX_LOGIN_PROJECTION_WAIT).await
}

#[cfg(test)]
pub(crate) async fn post_auth_cloud_resync_with_wait(
    profile: Option<&str>,
    state: &mut SessionState,
    wait: Duration,
) -> SyncOutboxDrainReport {
    clear_sync_cloud_access();
    let profile_name = profile.unwrap_or("default");
    let pull = try_cloud_pull(profile_name).await;
    let pref_keys = try_cloud_pull_preferences(state).await;
    let binding = matching_session_journal(state)
        .map(|writer| (writer.owner_scope().clone(), writer.session_id().to_owned()));
    let projection = append_cloud_pull_sync_journal_for_immediate_drain(
        state,
        profile_name,
        "post_login",
        &pull,
        &pref_keys,
    );
    let snapshot = crate::cli::cli_config::cli_utils::cli_owner_auth_snapshot();
    wait_for_post_auth_sync(projection, binding, snapshot, wait).await
}

async fn wait_for_post_auth_sync(
    projection: impl Future<Output = Result<bool, LoginJournalError>> + Send + 'static,
    binding: Option<(astra_services::OwnerScope, String)>,
    snapshot: crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot,
    wait: Duration,
) -> SyncOutboxDrainReport {
    let cloud_configured = snapshot.native_binding.is_some() || resolve_cloud_base().is_some();
    let binding_matches = binding
        .as_ref()
        .is_none_or(|(owner, _)| owner == &snapshot.owner_scope);
    static NEXT_LOGIN: AtomicU64 = AtomicU64::new(1);
    let login = NEXT_LOGIN.fetch_add(1, Ordering::Relaxed);
    let owner = snapshot.owner_scope.clone();
    if binding_matches && snapshot.is_current() {
        SYNC_OUTBOX_NOTICES.update(&owner, |state| {
            state.active_login = Some(login);
            state.login_projected = false;
        });
    }
    let job_snapshot = snapshot.clone();
    let failure_session = binding.as_ref().map(|(_, id)| id.clone());
    let mut job = tokio::spawn(async move {
        let projection = async {
            let result = projection.await;
            SYNC_OUTBOX_NOTICES.update(&owner, |state| {
                if state.active_login != Some(login) {
                    return;
                }
                match &result {
                    Ok(appended) => {
                        // Independent drains can confirm delivery after projection.
                        state.login_projected = true;
                        if *appended {
                            state.unbound_projection_failure = None;
                        }
                    }
                    Err(_) => state.active_login = None,
                }
            });
            result
        };
        let report = run_post_auth_sync(projection, binding, job_snapshot).await;
        if report.blocker != Some(SyncOutboxDrainBlocker::LocalSyncPending)
            || report.remaining_unconfirmed == 0
        {
            SYNC_OUTBOX_NOTICES.update(&owner, |state| {
                if state.active_login == Some(login) {
                    state.active_login = None;
                }
            });
        }
        report
    });
    let report = match tokio::time::timeout(wait, &mut job).await {
        Ok(Ok(report)) => report,
        Ok(Err(error)) => {
            tracing::warn!(?error, "post-login sync task failed");
            if binding_matches && snapshot.is_current() {
                notify_login_projection_failure(
                    &snapshot.owner_scope,
                    failure_session.as_deref(),
                    None,
                );
            }
            SyncOutboxDrainReport {
                cloud_configured,
                blocker: Some(SyncOutboxDrainBlocker::LocalJournalSync),
                ..Default::default()
            }
        }
        Err(_) => {
            // The job still owns projection and will drain when it finishes.
            // Existing independent backlog can proceed while it waits.
            if snapshot.is_current() {
                schedule_sync_outbox_drain();
            }
            SyncOutboxDrainReport {
                cloud_configured,
                blocker: Some(SyncOutboxDrainBlocker::LocalSyncPending),
                ..Default::default()
            }
        }
    };
    // Exactly one foreground outcome per login. A detached task may later
    // report a concrete failure, but cannot repeat this pending notice.
    if report.blocker == Some(SyncOutboxDrainBlocker::LocalSyncPending)
        && binding_matches
        && snapshot.is_current()
    {
        SYNC_OUTBOX_NOTICES.update(&snapshot.owner_scope, |state| {
            if state.active_login == Some(login) {
                state.login_pending = login;
            }
        });
    }
    report
}

pub(crate) async fn run_post_auth_sync(
    projection: impl Future<Output = Result<bool, LoginJournalError>> + Send,
    binding: Option<(astra_services::OwnerScope, String)>,
    snapshot: crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot,
) -> SyncOutboxDrainReport {
    let projection = projection.await;
    if let Err(error) = &projection {
        tracing::warn!(
            ?error,
            "post-login journal synchronization could not be confirmed"
        );
        if snapshot.is_current()
            && binding
                .as_ref()
                .is_none_or(|(owner, _)| owner == &snapshot.owner_scope)
        {
            notify_login_projection_failure(
                &snapshot.owner_scope,
                binding.as_ref().map(|(_, id)| id.as_str()),
                match error {
                    LoginJournalError::Append(_) => None,
                    LoginJournalError::Projection { marker_end, .. } => Some(*marker_end),
                },
            );
        }
        if let Some((owner, session_id)) = &binding {
            let _ = schedule_sync_outbox_journal_ingestion_for_owner(owner, session_id);
        }
    }
    let mut report = try_drain_sync_outbox_for_snapshot(SYNC_OUTBOX_DRAIN_LIMIT, &snapshot).await;
    let can_drain_remaining = report.blocker.is_none();
    if projection.is_err() {
        report
            .blocker
            .get_or_insert(SyncOutboxDrainBlocker::LocalJournalSync);
    }
    let snapshot_current = snapshot.is_current();
    if !snapshot_current
        || binding
            .as_ref()
            .is_some_and(|(owner, _)| owner != &snapshot.owner_scope)
    {
        // A new login for the same owner may have observed records while
        // this task held them in flight. Hand them to the current binding.
        if astra_services::local_owner_scope() == snapshot.owner_scope
            && (!snapshot_current || can_drain_remaining)
        {
            schedule_sync_outbox_drain();
        }
        // A result captured for a prior owner must not describe the
        // currently attached account or report its token as invalid.
        return SyncOutboxDrainReport {
            cloud_configured: report.cloud_configured,
            blocker: Some(SyncOutboxDrainBlocker::LocalSyncPending),
            ..Default::default()
        };
    }
    if report.remaining_unconfirmed > 0 && !report.is_incomplete() {
        report.blocker = Some(SyncOutboxDrainBlocker::LocalSyncPending);
    }
    if report.is_incomplete() {
        tracing::warn!(target: "astra_cli::cloud_sync", attempted = report.attempted,
                acked = report.acked, failed = report.failed, terminal = report.terminal,
                remaining_ready = report.remaining_ready, blocker = ?report.blocker,
                "post-authentication cloud sync did not fully converge");
    }
    if can_drain_remaining && snapshot.is_current() {
        schedule_sync_outbox_drain();
    } else if snapshot.is_current()
        && let Some(delay) = report.blocker.and_then(SyncOutboxDrainBlocker::retry_delay)
    {
        schedule_sync_outbox_drain_after(delay);
    }
    report
}

/// Network result owned by the initiating identity. Applying it never waits
/// for HTTP; the TUI can redraw, handle input and shut down during sync.
pub(crate) struct PostAuthCloudResync {
    pull: CloudPullResult,
    preferences: Vec<(String, String)>,
}

pub(crate) async fn prepare_post_auth_cloud_resync(
    owner: &crate::cli::cli_config::cli_utils::CliOwnerAuthSnapshot,
) -> PostAuthCloudResync {
    if owner.is_current() {
        // Reuse the canonical login wake: it clears access rejection and also
        // releases delivery workers waiting on the previous credential owner.
        clear_sync_cloud_access();
        schedule_sync_outbox_drain();
    }
    let preferences = match owner
        .native_binding
        .as_ref()
        .map(|binding| binding.endpoint().to_owned())
        .or_else(resolve_cloud_base)
    {
        Some(base) => {
            crate::cli::preferences_client::pull_all_preferences_for_owner(&base, owner).await
        }
        None => Err("cloud unconfigured".into()),
    };
    let pull = CloudPullResult {
        cloud_reachable: preferences.is_ok(),
    };
    let preferences = preferences.unwrap_or_else(|_| {
        tracing::warn!(target: "astra_cli::cloud_sync", operation = "post_auth_resync", error = "preference_pull_unavailable", "post-authentication preference pull skipped");
        Vec::new()
    });
    PostAuthCloudResync { pull, preferences }
}

pub(crate) struct CloudPreferenceSnapshot {
    values: BTreeMap<&'static str, String>,
    local_revisions: BTreeMap<&'static str, u64>,
}

/// Capture the initiating values. Explicit local commands also version their key,
/// so an on/off/on sequence cannot look unchanged and lose the newer intent.
pub(crate) fn cloud_preference_snapshot(state: &SessionState) -> CloudPreferenceSnapshot {
    let values = [
        (pref_keys::EXPLAIN_MODE, format!("{:?}", state.explain)),
        (
            pref_keys::NOTIFICATIONS_ENABLED,
            state.notifications_enabled.to_string(),
        ),
        (
            pref_keys::NOTIFICATION_METHOD,
            format!("{:?}", state.notification_method),
        ),
        (
            pref_keys::NOTIFICATION_THRESHOLD_SECS,
            state.notification_threshold_secs.to_string(),
        ),
        (
            pref_keys::BLOCKED_TOOLS,
            serde_json::to_string(
                &state
                    .tool_health_entries
                    .iter()
                    .map(|entry| &entry.name)
                    .collect::<Vec<_>>(),
            )
            .expect("string list serialization"),
        ),
    ]
    .into_iter()
    .collect();
    CloudPreferenceSnapshot {
        values,
        local_revisions: state.local_preference_revisions.clone(),
    }
}

pub(crate) fn apply_post_auth_cloud_resync(
    profile: Option<&str>,
    state: &mut SessionState,
    mut result: PostAuthCloudResync,
    baseline: &CloudPreferenceSnapshot,
) {
    let current = cloud_preference_snapshot(state);
    result.preferences.retain(|(key, _)| {
        baseline.local_revisions.get(key.as_str()) == current.local_revisions.get(key.as_str())
            && baseline
                .values
                .get(key.as_str())
                .is_some_and(|value| current.values.get(key.as_str()) == Some(value))
    });
    let keys = apply_cloud_preferences(state, &result.preferences);
    let binding = matching_session_journal(state)
        .map(|writer| (writer.owner_scope().clone(), writer.session_id().to_owned()));
    let projection = append_cloud_pull_sync_journal_for_immediate_drain(
        state,
        profile.unwrap_or("default"),
        "post_login",
        &result.pull,
        &keys,
    );
    let snapshot = crate::cli::cli_config::cli_utils::cli_owner_auth_snapshot();
    tokio::spawn(wait_for_post_auth_sync(
        projection,
        binding,
        snapshot,
        SYNC_OUTBOX_LOGIN_PROJECTION_WAIT,
    ));
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    #[test]
    fn journal_reconciliation_reports_archived_source_with_unprojected_tail() {
        use astra_services::session_journal::{self, JournalDirGuard};

        let temp = tempfile::tempdir().unwrap();
        let _guard = JournalDirGuard::new(temp.path());
        let owner = astra_services::OwnerScope::user("archive-tail-test").unwrap();
        let session = "archived-recovery-source";
        let writer = JournalWriter::for_owner(&owner, session).unwrap();
        writer
            .append(&JournalEvent::session_start(Some(session), None))
            .unwrap();
        let store = SyncOutboxStore::for_owner(&owner).unwrap();
        let projection =
            super::reconcile_sync_outbox_journals_for_owner_blocking(&owner, &[session.to_owned()]);
        assert!(matches!(&projection[0].1, Ok(true)));
        let cursor = store.journal_source_offset(session).unwrap();
        assert!(cursor > 0);
        writer
            .append(&JournalEvent::config_change(Some(session), "model", "tail"))
            .unwrap();
        let discovered = session_journal::list_sessions_for_owner(&owner).unwrap();
        assert_eq!(discovered, [session]);
        let older = std::time::SystemTime::now() - Duration::from_secs(10 * 86400);
        std::fs::File::open(writer.path())
            .unwrap()
            .set_times(std::fs::FileTimes::new().set_modified(older))
            .unwrap();
        let maintenance =
            session_journal::run_session_maintenance_for_owner(&owner, None, 30, 7).unwrap();
        assert_eq!(
            maintenance.journals_compressed, 1,
            "{:?}",
            maintenance.errors
        );

        let result = super::reconcile_sync_outbox_journals_for_owner_blocking(&owner, &discovered);
        assert_eq!(
            result[0].1.as_ref().unwrap_err().kind(),
            std::io::ErrorKind::NotFound
        );
        assert_eq!(store.journal_source_offset(session).unwrap(), cursor);
        assert!(writer.path().with_extension("jsonl.gz").is_file());
        assert!(!writer.path().exists());
    }

    use super::{
        CloudPullResult, JournalIngestFailureDisposition, JournalIngestRetryBudget,
        JournalIngestScheduleOutcome, MAX_SYNC_OUTBOX_BATCH_EVENTS,
        SYNC_OUTBOX_BATCH_BODY_LIMIT_BYTES, SYNC_OUTBOX_JOURNAL_INGEST_MAX_CONSECUTIVE_FAILURES,
        SYNC_OUTBOX_JOURNAL_INGEST_OVERFLOW, SYNC_OUTBOX_JOURNAL_INGEST_OVERFLOW_CAPACITY,
        SyncOutboxDeliveryBatch, SyncOutboxDrainReport, claim_sync_outbox_retry_wake_deadline,
        cloud_pull_warrants_sync_marker, defer_journal_ingest_hint, deliver_sync_outbox_records,
        deliver_sync_outbox_records_within, deliver_sync_outbox_session,
        next_sync_outbox_drain_delay, reconcile_sync_outbox_journal, record_settlement_result,
        release_sync_outbox_drain_schedule, release_sync_outbox_retry_wake_schedule,
        run_sync_outbox_io, schedule_sync_outbox_journal_ingestion,
        should_append_cloud_pull_journal, sync_outbox_session_batches,
        try_claim_sync_outbox_drain_schedule,
    };

    fn delivery_batches(
        records: Vec<SyncOutboxRecord>,
    ) -> impl Iterator<Item = SyncOutboxDeliveryBatch> {
        sync_outbox_session_batches(records, SYNC_OUTBOX_BATCH_BODY_LIMIT_BYTES).flatten()
    }

    fn delivery_batches_with_limit(
        records: Vec<SyncOutboxRecord>,
        byte_limit: usize,
    ) -> impl Iterator<Item = SyncOutboxDeliveryBatch> {
        sync_outbox_session_batches(records, byte_limit).flatten()
    }
    use astra_services::session_journal::{JournalEvent, JournalWriter, ProcessJournalDirGuard};
    use astra_services::{
        SyncDomain, SyncOutboxDeliverySettlement, SyncOutboxRecord, SyncOutboxRecordState,
        SyncOutboxSettlementReport, SyncOutboxStatus, SyncOutboxStore,
    };
    use fs2::FileExt;

    fn delivery_record(sequence: u64, session_id: &str) -> SyncOutboxRecord {
        SyncOutboxRecord {
            schema_version: 2,
            sequence,
            record_id: format!("record-{sequence}"),
            domain: SyncDomain::Events,
            session_id: session_id.to_string(),
            event_type: "journal".to_string(),
            event_ts: String::new(),
            payload_hash: format!("sha256:{sequence}"),
            payload: serde_json::json!({}),
            state: SyncOutboxRecordState::Pending,
            next_retry_after_unix_ms: None,
            last_error: None,
            last_error_at_unix_ms: None,
            created_at_unix_ms: 0,
            updated_at_unix_ms: 0,
            acked_at_unix_ms: None,
        }
    }

    async fn mount_sync_outbox_reconciliation(
        server: &wiremock::MockServer,
        records: &[SyncOutboxRecord],
        confirmed: &[bool],
    ) {
        use astra_sync_protocol::{
            SyncOutboxAck, SyncOutboxBatchResponse, SyncOutboxIngestionStatus,
            SyncOutboxReconcileRequest,
        };
        use wiremock::matchers::{body_json, method, path};
        use wiremock::{Mock, ResponseTemplate};

        assert_eq!(records.len(), confirmed.len());
        let request = SyncOutboxReconcileRequest::new(
            records
                .iter()
                .map(|record| record.record_id.clone())
                .collect(),
        );
        let acks = records
            .iter()
            .zip(confirmed)
            .filter(|(_, confirmed)| **confirmed)
            .map(|(record, _)| {
                SyncOutboxAck::new(
                    &record.record_id,
                    &record.payload_hash,
                    SyncOutboxIngestionStatus::IdempotentReplay,
                )
            })
            .collect();
        Mock::given(method("POST"))
            .and(path("/sync/outbox/events/reconcile"))
            .and(body_json(serde_json::to_value(request).unwrap()))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(SyncOutboxBatchResponse::new(acks, Vec::new())),
            )
            .expect(1)
            .mount(server)
            .await;
    }

    fn sync_outbox_conflict_response(error_code: &str) -> wiremock::ResponseTemplate {
        wiremock::ResponseTemplate::new(409).set_body_json(
            astra_core::ErrorResponse::new("sync outbox request rejected")
                .with_error_code(error_code),
        )
    }

    async fn assert_one_batch_and_reconciliation_request(server: &wiremock::MockServer) {
        let requests = server
            .received_requests()
            .await
            .expect("received outbox requests");
        assert_eq!(
            requests.len(),
            2,
            "one batch POST and one reconciliation POST; no per-record calls"
        );
        assert!(
            requests
                .iter()
                .all(|request| request.method.as_str() == "POST")
        );
        assert_eq!(
            requests
                .iter()
                .filter(|request| request.url.path() == "/sync/outbox/events")
                .count(),
            1
        );
        assert_eq!(
            requests
                .iter()
                .filter(|request| request.url.path() == "/sync/outbox/events/reconcile")
                .count(),
            1
        );
    }

    #[test]
    fn delivery_batches_are_bounded_and_session_ordered() {
        let batches = delivery_batches(vec![
            delivery_record(1, "session-a"),
            delivery_record(2, "session-b"),
            delivery_record(3, "session-a"),
        ])
        .collect::<Vec<_>>();
        assert_eq!(batches.len(), 2);
        assert_eq!(
            batches[0]
                .records
                .iter()
                .map(|record| record.sequence)
                .collect::<Vec<_>>(),
            vec![1, 3]
        );
        assert!(batches.iter().all(|batch| {
            let session_id = &batch.records[0].session_id;
            batch
                .records
                .iter()
                .all(|record| &record.session_id == session_id)
        }));

        let oversized = (0..=MAX_SYNC_OUTBOX_BATCH_EVENTS as u64)
            .map(|sequence| delivery_record(sequence, "session-a"))
            .collect();
        let batches = delivery_batches(oversized).collect::<Vec<_>>();
        assert_eq!(
            batches
                .iter()
                .map(|batch| batch.records.len())
                .collect::<Vec<_>>(),
            vec![MAX_SYNC_OUTBOX_BATCH_EVENTS, 1]
        );
        assert!(
            batches[0]
                .records
                .windows(2)
                .all(|pair| pair[0].sequence < pair[1].sequence)
        );
    }

    #[test]
    fn delivery_batches_also_bound_encoded_body_bytes() {
        let records = (1..=3)
            .map(|sequence| {
                let mut record = delivery_record(sequence, "session-a");
                record.payload = serde_json::json!({"blob": "x".repeat(900)});
                record
            })
            .collect();
        let batches = delivery_batches_with_limit(records, 2_048).collect::<Vec<_>>();
        assert_eq!(batches.len(), 3);
        assert!(batches.iter().all(|batch| {
            serde_json::to_vec(&batch.request)
                .expect("batch JSON")
                .len()
                <= 2_048
        }));

        let mut oversized = delivery_record(4, "session-a");
        oversized.payload = serde_json::json!({"blob": "x".repeat(3_000)});
        let batches = delivery_batches_with_limit(vec![oversized], 2_048).collect::<Vec<_>>();
        assert_eq!(
            batches.len(),
            1,
            "an oversized singleton must not be dropped"
        );
        assert_eq!(batches[0].records.len(), 1);
    }

    #[test]
    fn sync_notice_describes_available_recovery() {
        let retry = SyncOutboxDrainReport {
            failed: 1,
            ..Default::default()
        };
        assert!(retry.user_notice().unwrap().contains("background retry"));
        let terminal = SyncOutboxDrainReport {
            terminal: 1,
            ..Default::default()
        };
        let notice = terminal.user_notice().unwrap();
        assert!(notice.contains("astra doctor"));
        assert!(!notice.contains("/sync"));
        let missing_auth = SyncOutboxDrainReport {
            blocker: Some(super::SyncOutboxDrainBlocker::MissingAccessToken),
            ..Default::default()
        };
        assert!(missing_auth.user_notice().unwrap().contains("/login"));
        for blocker in [
            super::SyncOutboxDrainBlocker::LocalOutboxRead,
            super::SyncOutboxDrainBlocker::LocalSettlementWrite,
            super::SyncOutboxDrainBlocker::LocalStatusRead,
        ] {
            assert!(blocker.retry_delay().is_some());
            assert!(
                SyncOutboxDrainReport {
                    blocker: Some(blocker),
                    ..Default::default()
                }
                .user_notice()
                .unwrap()
                .contains("retry")
            );
        }
    }

    #[tokio::test]
    async fn slow_session_does_not_block_other_sessions_from_starting() {
        use astra_sync_protocol::{
            SyncOutboxAck, SyncOutboxBatchResponse, SyncOutboxIngestionStatus,
        };
        use astra_thin_client::ThinClient;
        use wiremock::matchers::{body_json, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let client = ThinClient::new(&server.uri(), None).unwrap();
        let records = (0..9)
            .map(|index| delivery_record(index, &format!("session-{index:02}")))
            .collect::<Vec<_>>();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let started_tx = std::sync::Arc::new(std::sync::Mutex::new(Some(started_tx)));
        for (index, record) in records.iter().enumerate() {
            let request =
                astra_sync_protocol::SyncOutboxEventBatch::new(vec![record.delivery_event()]);
            let response = ResponseTemplate::new(200).set_body_json(SyncOutboxBatchResponse::new(
                vec![SyncOutboxAck::new(
                    &record.record_id,
                    &record.payload_hash,
                    SyncOutboxIngestionStatus::Created,
                )],
                Vec::new(),
            ));
            let mock = Mock::given(method("POST"))
                .and(path("/sync/outbox/events"))
                .and(body_json(serde_json::to_value(request).unwrap()));
            if index == 0 {
                mock.respond_with(response.set_delay(Duration::from_secs(5)))
                    .mount(&server)
                    .await;
            } else if index == 8 {
                let started_tx = std::sync::Arc::clone(&started_tx);
                mock.respond_with(move |_: &wiremock::Request| {
                    if let Some(sender) = started_tx.lock().unwrap().take() {
                        let _ = sender.send(());
                    }
                    response.clone()
                })
                .mount(&server)
                .await;
            } else {
                mock.respond_with(response).mount(&server).await;
            }
        }
        let delivery =
            tokio::spawn(
                async move { deliver_sync_outbox_records(&client, "token", records).await },
            );
        let ninth_started = tokio::time::timeout(Duration::from_secs(2), started_rx).await;
        delivery.abort();
        let _ = delivery.await;
        assert!(matches!(ninth_started, Ok(Ok(()))));
    }

    #[tokio::test]
    async fn unresolved_batch_defers_later_batches_for_the_same_session() {
        use astra_thin_client::ThinClient;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let client = ThinClient::new(&server.uri(), None).unwrap();
        let records = (1..=3)
            .map(|sequence| {
                let mut record = delivery_record(sequence, "session-a");
                record.payload = serde_json::json!({"blob": "x".repeat(900)});
                record
            })
            .collect::<Vec<_>>();
        Mock::given(method("POST"))
            .and(path("/sync/outbox/events"))
            .respond_with(ResponseTemplate::new(503))
            .expect(1)
            .mount(&server)
            .await;
        mount_sync_outbox_reconciliation(&server, &records[..1], &[false]).await;
        let batches = sync_outbox_session_batches(records, 2_048).next().unwrap();
        let (settlements, _) = deliver_sync_outbox_session(
            &client,
            "token",
            batches,
            Instant::now() + Duration::from_secs(10),
            None,
            &super::SyncOutboxDeliveryControl::default(),
        )
        .await;
        assert_eq!(settlements.len(), 3);
        assert!(settlements.iter().all(|settlement| matches!(
            settlement,
            astra_services::SyncOutboxDeliverySettlement::Deferred { .. }
        )));
        server.verify().await;
        assert_one_batch_and_reconciliation_request(&server).await;
    }

    #[tokio::test]
    async fn expired_drain_deadline_defers_without_requests() {
        use astra_thin_client::ThinClient;
        use wiremock::MockServer;

        let server = MockServer::start().await;
        let client = ThinClient::new(&server.uri(), None).expect("thin client");
        let records = vec![
            delivery_record(1, "session-a"),
            delivery_record(2, "session-b"),
        ];

        let (settlements, _, _) = deliver_sync_outbox_records_within(
            &client,
            "token",
            records.clone(),
            Instant::now() - Duration::from_millis(1),
            None,
        )
        .await;

        assert_eq!(settlements.len(), records.len());
        assert!(settlements.iter().all(|settlement| matches!(
            settlement,
            astra_services::SyncOutboxDeliverySettlement::Deferred { .. }
        )));
        assert!(
            server
                .received_requests()
                .await
                .expect("recorded requests")
                .is_empty(),
            "an expired drain deadline must not start more requests"
        );
    }

    #[tokio::test]
    async fn singleton_conflict_with_different_payload_is_terminal() {
        use astra_sync_protocol::SyncOutboxEventBatch;
        use astra_thin_client::ThinClient;
        use wiremock::matchers::{body_json, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let client = ThinClient::new(&server.uri(), None).expect("thin client");
        let record = delivery_record(1, "session-a");
        let request = SyncOutboxEventBatch::new(vec![record.delivery_event()]);
        Mock::given(method("POST"))
            .and(path("/sync/outbox/events"))
            .and(body_json(serde_json::to_value(&request).unwrap()))
            .respond_with(sync_outbox_conflict_response(
                astra_sync_protocol::SYNC_OUTBOX_RECORD_CONFLICT_ERROR_CODE,
            ))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/sync/outbox/events/reconcile"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "schema_version": 1,
                "acks": [{
                    "record_id": record.record_id,
                    "payload_hash": "sha256:someone-else",
                    "ingestion_status": "idempotent_replay"
                }],
                "rejections": []
            })))
            .expect(1)
            .mount(&server)
            .await;

        let (settlements, _) = deliver_sync_outbox_records(&client, "token", vec![record]).await;
        assert!(
            matches!(
                settlements.as_slice(),
                [astra_services::SyncOutboxDeliverySettlement::Rejected { .. }]
            ),
            "a permanent payload conflict must be rejected instead of deferred: {settlements:?}"
        );
        server.verify().await;
    }

    #[tokio::test]
    async fn request_level_rejection_preserves_records_and_session_order() {
        use astra_thin_client::ThinClient;
        use wiremock::matchers::{body_json, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let client = ThinClient::new(&server.uri(), None).expect("thin client");
        let records = (1..=MAX_SYNC_OUTBOX_BATCH_EVENTS + 1)
            .map(|sequence| delivery_record(sequence as u64, "session-a"))
            .collect::<Vec<_>>();
        let batches = delivery_batches(records.clone()).collect::<Vec<_>>();
        assert_eq!(batches.len(), 2);
        Mock::given(method("POST"))
            .and(path("/sync/outbox/events"))
            .and(body_json(
                serde_json::to_value(&batches[0].request).unwrap(),
            ))
            .respond_with(ResponseTemplate::new(400).set_body_string("unsupported batch schema"))
            .expect(1)
            .mount(&server)
            .await;
        let (settlements, _) = deliver_sync_outbox_records(&client, "token", records).await;
        let first_batch_len = batches[0].records.len();
        assert!(settlements[..first_batch_len].iter().all(|settlement| {
            matches!(
                settlement,
                astra_services::SyncOutboxDeliverySettlement::Deferred { error, .. }
                    if error.contains("HTTP 400")
            )
        }));
        assert!(matches!(
            &settlements[first_batch_len],
            astra_services::SyncOutboxDeliverySettlement::Deferred { .. }
        ));
        server.verify().await;
        assert!(
            server
                .received_requests()
                .await
                .expect("recorded requests")
                .iter()
                .all(|request| request.url.path() == "/sync/outbox/events"),
            "a request-level rejection must not trigger reconciliation or send later records"
        );
    }

    #[tokio::test]
    async fn batch_verdicts_settle_rejections_and_ack_siblings() {
        use astra_sync_protocol::{
            SyncOutboxAck, SyncOutboxBatchResponse, SyncOutboxEventBatch,
            SyncOutboxIngestionStatus, SyncOutboxRejection,
        };
        use astra_thin_client::ThinClient;
        use wiremock::matchers::{body_json, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let client = ThinClient::new(&server.uri(), None).expect("thin client");
        let records = vec![
            delivery_record(1, "session-a"),
            delivery_record(2, "session-a"),
            delivery_record(3, "session-a"),
        ];
        Mock::given(method("POST"))
            .and(path("/sync/outbox/events"))
            .and(body_json(
                serde_json::to_value(SyncOutboxEventBatch::new(
                    records
                        .iter()
                        .map(SyncOutboxRecord::delivery_event)
                        .collect(),
                ))
                .unwrap(),
            ))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(SyncOutboxBatchResponse::new(
                    vec![
                        SyncOutboxAck::new(
                            &records[0].record_id,
                            &records[0].payload_hash,
                            SyncOutboxIngestionStatus::Created,
                        ),
                        SyncOutboxAck::new(
                            &records[2].record_id,
                            &records[2].payload_hash,
                            SyncOutboxIngestionStatus::Created,
                        ),
                    ],
                    vec![SyncOutboxRejection::new(
                        &records[1].record_id,
                        astra_sync_protocol::SYNC_OUTBOX_RECORD_CONFLICT_ERROR_CODE,
                        "stored payload differs",
                    )],
                )),
            )
            .expect(1)
            .mount(&server)
            .await;

        let (settlements, _) = deliver_sync_outbox_records(&client, "token", records).await;
        assert_eq!(settlements.len(), 3);
        for (index, settlement) in settlements.iter().enumerate() {
            match settlement {
                astra_services::SyncOutboxDeliverySettlement::Ack { record_id, .. } => {
                    assert_ne!(index, 1);
                    assert_eq!(record_id, &format!("record-{}", index + 1));
                }
                astra_services::SyncOutboxDeliverySettlement::Rejected { record_id, .. } => {
                    assert_eq!(index, 1);
                    assert_eq!(record_id, "record-2");
                }
                astra_services::SyncOutboxDeliverySettlement::Deferred { .. } => {
                    panic!("a record verdict must not be deferred");
                }
            }
        }
        server.verify().await;
        assert_eq!(
            server
                .received_requests()
                .await
                .expect("recorded requests")
                .len(),
            1,
            "record verdicts must be settled from the single batch response"
        );
    }

    #[tokio::test]
    async fn server_failures_defer_without_record_isolation() {
        use astra_thin_client::ThinClient;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let client = ThinClient::new(&server.uri(), None).expect("thin client");
        let records = vec![
            delivery_record(1, "session-a"),
            delivery_record(2, "session-a"),
        ];
        Mock::given(method("POST"))
            .and(path("/sync/outbox/events"))
            .respond_with(ResponseTemplate::new(500))
            .expect(1)
            .mount(&server)
            .await;
        mount_sync_outbox_reconciliation(&server, &records, &[false, false]).await;

        let (settlements, _) = deliver_sync_outbox_records(&client, "token", records).await;
        assert_eq!(settlements.len(), 2);
        assert!(settlements.iter().all(|settlement| matches!(
            settlement,
            astra_services::SyncOutboxDeliverySettlement::Deferred { .. }
        )));
        server.verify().await;
        assert_one_batch_and_reconciliation_request(&server).await;
    }

    #[tokio::test]
    async fn unknown_reconciliation_defers_record_rejection() {
        use astra_thin_client::ThinClient;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let client = ThinClient::new(&server.uri(), None).expect("thin client");
        let records = vec![
            delivery_record(1, "session-a"),
            delivery_record(2, "session-a"),
        ];
        Mock::given(method("POST"))
            .and(path("/sync/outbox/events"))
            .respond_with(ResponseTemplate::new(409))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/sync/outbox/events/reconcile"))
            .respond_with(ResponseTemplate::new(503))
            .expect(1)
            .mount(&server)
            .await;

        let (settlements, _) = deliver_sync_outbox_records(&client, "token", records).await;
        assert_eq!(settlements.len(), 2);
        assert!(settlements.iter().all(|settlement| matches!(
            settlement,
            astra_services::SyncOutboxDeliverySettlement::Deferred { .. }
        )));
        server.verify().await;
        assert_one_batch_and_reconciliation_request(&server).await;
    }

    #[tokio::test]
    async fn lost_batch_ack_reconciles_without_reposting_committed_records() {
        use astra_thin_client::ThinClient;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let client = ThinClient::new(&server.uri(), None).expect("thin client");
        let records = vec![
            delivery_record(1, "session-a"),
            delivery_record(2, "session-a"),
        ];
        Mock::given(method("POST"))
            .and(path("/sync/outbox/events"))
            .respond_with(ResponseTemplate::new(500).set_body_string("gateway lost the response"))
            .expect(1)
            .mount(&server)
            .await;
        mount_sync_outbox_reconciliation(&server, &records, &[true, true]).await;

        let (settlements, _) = deliver_sync_outbox_records(&client, "token", records.clone()).await;
        assert_eq!(settlements.len(), records.len());
        for (settlement, record) in settlements.iter().zip(&records) {
            match settlement {
                astra_services::SyncOutboxDeliverySettlement::Ack { record_id, .. } => {
                    assert_eq!(record_id, &record.record_id);
                }
                astra_services::SyncOutboxDeliverySettlement::Rejected { error, .. }
                | astra_services::SyncOutboxDeliverySettlement::Deferred { error, .. } => {
                    panic!("committed record must reconcile after a lost ACK: {error}");
                }
            }
        }
        server.verify().await;
        assert_one_batch_and_reconciliation_request(&server).await;
    }

    #[tokio::test]
    async fn session_conflict_does_not_isolate_records() {
        use astra_sync_protocol::SyncOutboxEventBatch;
        use astra_thin_client::ThinClient;
        use wiremock::matchers::{body_json, method, path};
        use wiremock::{Mock, MockServer};

        let server = MockServer::start().await;
        let client = ThinClient::new(&server.uri(), None).expect("thin client");
        let records = vec![
            delivery_record(1, "session-a"),
            delivery_record(2, "session-a"),
        ];
        let request = SyncOutboxEventBatch::new(
            records
                .iter()
                .map(SyncOutboxRecord::delivery_event)
                .collect(),
        );
        Mock::given(method("POST"))
            .and(path("/sync/outbox/events"))
            .and(body_json(serde_json::to_value(request).unwrap()))
            .respond_with(sync_outbox_conflict_response(
                astra_sync_protocol::SYNC_OUTBOX_SESSION_UNAVAILABLE_ERROR_CODE,
            ))
            .expect(1)
            .mount(&server)
            .await;

        let (settlements, _) = deliver_sync_outbox_records(&client, "token", records).await;
        assert_eq!(settlements.len(), 2);
        assert!(settlements.iter().all(|settlement| matches!(
            settlement,
            astra_services::SyncOutboxDeliverySettlement::Rejected { .. }
        )));
        server.verify().await;
        assert_eq!(
            server
                .received_requests()
                .await
                .expect("recorded requests")
                .len(),
            1,
            "a deleted session must fail the batch without reconciliation"
        );
    }

    #[test]
    fn event_body_keeps_journal_metadata_only_in_content() {
        use astra_sync_protocol::SyncOutboxEventBatch;

        let mut record = delivery_record(1, "session-a");
        record.payload = serde_json::json!({
            "metadata": {"large": "x".repeat(2_200_000)},
        });
        let event = record.delivery_event();
        assert_eq!(event["metadata"].as_object().unwrap().len(), 1);
        assert!(event["metadata"].get("large").is_none());
        let content: serde_json::Value =
            serde_json::from_str(event["content"].as_str().unwrap()).unwrap();
        assert_eq!(
            content["metadata"]["large"].as_str().unwrap().len(),
            2_200_000
        );

        let batch = SyncOutboxEventBatch::new(vec![event]);
        assert!(
            serde_json::to_vec(&batch).unwrap().len() < super::SYNC_OUTBOX_BATCH_BODY_LIMIT_BYTES,
            "metadata should not be duplicated into the outer request envelope"
        );
    }

    #[tokio::test]
    async fn retryable_client_errors_defer_without_reconciliation() {
        use astra_thin_client::ThinClient;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        for status in [401, 402, 403, 407, 408, 423, 425, 429] {
            let server = MockServer::start().await;
            let client = ThinClient::new(&server.uri(), None).expect("thin client");
            let expected_retry_after = match status {
                401 | 403 => Some(Duration::ZERO),
                429 => Some(Duration::from_secs(3_600)),
                _ => Some(super::SYNC_OUTBOX_SERVICE_RETRY_DELAY * 2),
            };
            let mut response = ResponseTemplate::new(status).set_body_string("retry later");
            if status == 429 {
                response = response.insert_header("retry-after", "3600");
            }
            Mock::given(method("POST"))
                .and(path("/sync/outbox/events"))
                .respond_with(response)
                .expect(1)
                .mount(&server)
                .await;

            let record = delivery_record(u64::from(status), &format!("session-{status}"));
            let (settlements, blocked) =
                deliver_sync_outbox_records(&client, "token", vec![record]).await;
            assert_eq!(blocked, matches!(status, 401 | 403));
            assert!(matches!(
                settlements.as_slice(),
                [astra_services::SyncOutboxDeliverySettlement::Deferred {
                    error,
                    retry_after,
                    ..
                }] if error.contains(&format!("HTTP {status}"))
                    && *retry_after == expected_retry_after
            ));
            assert_eq!(
                server.received_requests().await.unwrap().len(),
                1,
                "retryable HTTP {status} must not trigger reconciliation"
            );
            server.verify().await;
        }
    }

    #[tokio::test]
    async fn access_denial_stops_starting_more_session_requests() {
        use astra_thin_client::ThinClient;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/sync/outbox/events"))
            .respond_with(ResponseTemplate::new(401))
            .mount(&server)
            .await;
        let client = ThinClient::new(&server.uri(), None).unwrap();
        let records = (1..=20)
            .map(|sequence| delivery_record(sequence, &format!("session-{sequence}")))
            .collect();
        let (settlements, blocked) = deliver_sync_outbox_records(&client, "token", records).await;
        assert!(blocked);
        assert_eq!(settlements.len(), 20);
        assert!(settlements.iter().all(|settlement| matches!(
            settlement,
            astra_services::SyncOutboxDeliverySettlement::Deferred {
                retry_after: Some(delay), ..
            } if *delay == Duration::ZERO
        )));
        let requests = server.received_requests().await.unwrap().len();
        assert!((1..=8).contains(&requests), "sent {requests} requests");
    }

    #[tokio::test]
    async fn access_denial_keeps_later_session_batches_immediately_retryable() {
        use astra_thin_client::ThinClient;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/sync/outbox/events"))
            .respond_with(ResponseTemplate::new(403))
            .expect(1)
            .mount(&server)
            .await;
        let client = ThinClient::new(&server.uri(), None).unwrap();
        let records = (1..=3)
            .map(|sequence| {
                let mut record = delivery_record(sequence, "session-a");
                record.payload = serde_json::json!({"blob": "x".repeat(900)});
                record
            })
            .collect();
        let batches = sync_outbox_session_batches(records, 2_048).next().unwrap();
        let (settlements, blocked) = deliver_sync_outbox_session(
            &client,
            "token",
            batches,
            Instant::now() + Duration::from_secs(10),
            None,
            &super::SyncOutboxDeliveryControl::default(),
        )
        .await;
        assert!(blocked);
        assert_eq!(settlements.len(), 3);
        assert!(settlements.iter().all(|settlement| matches!(
            settlement,
            astra_services::SyncOutboxDeliverySettlement::Deferred {
                retry_after: Some(delay), ..
            } if *delay == Duration::ZERO
        )));
        server.verify().await;
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn new_login_interrupts_network_wait_without_losing_completed_ack() {
        use crate::cli::cli_config::cli_utils::{
            cli_owner_auth_snapshot, install_cli_profile_identity_for_test,
        };
        use astra_services::SyncOutboxDeliverySettlement;
        use astra_sync_protocol::{
            SyncOutboxAck, SyncOutboxBatchResponse, SyncOutboxEventBatch, SyncOutboxIngestionStatus,
        };
        use astra_thin_client::ThinClient;
        use std::sync::{Arc, Mutex};
        use wiremock::matchers::{body_json, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let _credentials = crate::tests::isolate_credentials();
        for waiting_on_reconcile in [false, true] {
            let _owner = install_cli_profile_identity_for_test("a", Some("account-a")).unwrap();
            let snapshot = cli_owner_auth_snapshot();
            let server = MockServer::start().await;
            let client = ThinClient::new(&server.uri(), None).unwrap();
            let records = (1..=3)
                .map(|sequence| {
                    let mut record = delivery_record(sequence, "session-a");
                    record.payload = serde_json::json!({"blob": "x".repeat(900)});
                    record
                })
                .collect::<Vec<_>>();
            let first_id = records[0].record_id.clone();
            let body = |record: &SyncOutboxRecord| {
                serde_json::to_value(SyncOutboxEventBatch::new(vec![record.delivery_event()]))
                    .unwrap()
            };
            Mock::given(method("POST"))
                .and(path("/sync/outbox/events"))
                .and(body_json(body(&records[0])))
                .respond_with(ResponseTemplate::new(200).set_body_json(
                    SyncOutboxBatchResponse::new(
                        vec![SyncOutboxAck::new(
                            &records[0].record_id,
                            &records[0].payload_hash,
                            SyncOutboxIngestionStatus::Created,
                        )],
                        Vec::new(),
                    ),
                ))
                .expect(1)
                .mount(&server)
                .await;
            let (started_tx, started_rx) = tokio::sync::oneshot::channel();
            let started_tx = Arc::new(Mutex::new(Some(started_tx)));
            let waiting = move |_: &wiremock::Request| {
                if let Some(started) = started_tx.lock().unwrap().take() {
                    let _ = started.send(());
                }
                ResponseTemplate::new(200).set_delay(Duration::from_secs(30))
            };
            let second = Mock::given(method("POST"))
                .and(path("/sync/outbox/events"))
                .and(body_json(body(&records[1])));
            if waiting_on_reconcile {
                second
                    .respond_with(ResponseTemplate::new(503))
                    .expect(1)
                    .mount(&server)
                    .await;
                Mock::given(method("POST"))
                    .and(path("/sync/outbox/events/reconcile"))
                    .respond_with(waiting)
                    .expect(1)
                    .mount(&server)
                    .await;
            } else {
                second.respond_with(waiting).expect(1).mount(&server).await;
            }
            let batches = sync_outbox_session_batches(records, 2_048).next().unwrap();
            let delivery = tokio::spawn(async move {
                deliver_sync_outbox_session(
                    &client,
                    "token",
                    batches,
                    Instant::now() + Duration::from_secs(60),
                    Some(&snapshot),
                    &super::SyncOutboxDeliveryControl::default(),
                )
                .await
            });
            tokio::time::timeout(Duration::from_secs(5), started_rx)
                .await
                .unwrap()
                .unwrap();
            let _new_owner = install_cli_profile_identity_for_test("b", Some("account-b")).unwrap();
            super::clear_sync_cloud_access();
            let (settlements, blocked) = tokio::time::timeout(Duration::from_secs(5), delivery)
                .await
                .unwrap()
                .unwrap();
            assert!(!blocked);
            assert!(
                matches!(&settlements[0], SyncOutboxDeliverySettlement::Ack { record_id, .. } if record_id == &first_id)
            );
            assert_eq!(settlements.len(), 3);
            assert!(settlements[1..].iter().all(|settlement| matches!(
                settlement,
                SyncOutboxDeliverySettlement::Deferred { retry_after: Some(delay), .. } if *delay == Duration::ZERO
            )));
            server.verify().await;
        }
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn new_login_interrupts_wait_for_old_credentials() {
        use crate::cli::auth_flow::{AuthTokenPayload, save_profile_auth_tokens};
        use crate::cli::cli_config::cli_utils::{
            cli_owner_auth_snapshot, install_cli_profile_identity_for_test,
        };
        use std::future::Future;

        let _credentials = crate::tests::isolate_credentials();
        let _owner = install_cli_profile_identity_for_test("sync-test", Some("account")).unwrap();
        let tokens = |access: &str| AuthTokenPayload {
            user_id: "account".into(),
            access_token: access.into(),
            refresh_token: "refresh".into(),
        };
        save_profile_auth_tokens(Some("sync-test"), "user", &tokens("old")).unwrap();
        let snapshot = cli_owner_auth_snapshot();
        let binding = snapshot.legacy_binding.as_ref().unwrap().clone();
        let old_pair = binding.pair.lock().await;
        let (waiting_tx, waiting_rx) = tokio::sync::oneshot::channel();
        let resolver = tokio::spawn(async move {
            let mut token = Box::pin(super::sync_access_token(
                &snapshot,
                super::next_sync_observation(),
            ));
            let mut waiting_tx = Some(waiting_tx);
            std::future::poll_fn(|cx| {
                let result = token.as_mut().poll(cx);
                if result.is_pending()
                    && let Some(waiting) = waiting_tx.take()
                {
                    let _ = waiting.send(());
                }
                result
            })
            .await
        });
        tokio::time::timeout(Duration::from_secs(5), waiting_rx)
            .await
            .unwrap()
            .unwrap();
        save_profile_auth_tokens(Some("sync-test"), "user", &tokens("new")).unwrap();
        super::clear_sync_cloud_access();
        assert!(
            tokio::time::timeout(Duration::from_secs(5), resolver)
                .await
                .unwrap()
                .unwrap()
                .is_none()
        );
        drop(old_pair);
    }

    #[tokio::test]
    async fn reconciliation_access_denial_remains_pending_for_relogin() {
        use astra_thin_client::ThinClient;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        for status in [401, 403] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/sync/outbox/events"))
                .respond_with(ResponseTemplate::new(502))
                .expect(1)
                .mount(&server)
                .await;
            Mock::given(method("POST"))
                .and(path("/sync/outbox/events/reconcile"))
                .respond_with(ResponseTemplate::new(status))
                .expect(1)
                .mount(&server)
                .await;
            let client = ThinClient::new(&server.uri(), None).unwrap();
            let (settlements, blocked) =
                deliver_sync_outbox_records(&client, "token", vec![delivery_record(1, "a")]).await;
            assert!(blocked);
            assert!(matches!(settlements.as_slice(), [
                astra_services::SyncOutboxDeliverySettlement::Deferred {
                    retry_after: Some(delay), error, ..
                }
            ] if *delay == Duration::ZERO && error.contains(&format!("HTTP {status}"))));
            server.verify().await;
        }
    }

    #[tokio::test]
    async fn access_denial_does_not_discard_another_sessions_ack() {
        use astra_sync_protocol::{
            SyncOutboxAck, SyncOutboxBatchResponse, SyncOutboxIngestionStatus,
        };
        use astra_thin_client::ThinClient;
        use wiremock::matchers::{body_json, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let denied = delivery_record(1, "denied");
        let accepted = delivery_record(2, "accepted");
        let request = |record: &SyncOutboxRecord| {
            serde_json::to_value(astra_sync_protocol::SyncOutboxEventBatch::new(vec![
                record.delivery_event(),
            ]))
            .unwrap()
        };
        Mock::given(method("POST"))
            .and(path("/sync/outbox/events"))
            .and(body_json(request(&denied)))
            .respond_with(ResponseTemplate::new(401))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/sync/outbox/events"))
            .and(body_json(request(&accepted)))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(SyncOutboxBatchResponse::new(
                    vec![SyncOutboxAck::new(
                        &accepted.record_id,
                        &accepted.payload_hash,
                        SyncOutboxIngestionStatus::Created,
                    )],
                    Vec::new(),
                )),
            )
            .expect(1)
            .mount(&server)
            .await;
        let client = ThinClient::new(&server.uri(), None).unwrap();
        let (settlements, blocked) =
            deliver_sync_outbox_records(&client, "token", vec![denied, accepted]).await;
        assert!(blocked);
        assert!(settlements.iter().any(|result| matches!(
            result, astra_services::SyncOutboxDeliverySettlement::Ack { record_id, .. } if record_id == "record-2"
        )));
        assert!(settlements.iter().any(|result| matches!(
            result, astra_services::SyncOutboxDeliverySettlement::Deferred { record_id, .. } if record_id == "record-1"
        )));
        server.verify().await;
    }

    #[tokio::test]
    async fn reconciliation_rate_limit_preserves_server_retry_delay() {
        use astra_thin_client::ThinClient;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let client = ThinClient::new(&server.uri(), None).expect("thin client");
        Mock::given(method("POST"))
            .and(path("/sync/outbox/events"))
            .respond_with(ResponseTemplate::new(500).set_body_string("unavailable"))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/sync/outbox/events/reconcile"))
            .respond_with(
                ResponseTemplate::new(429)
                    .set_body_string("slow down")
                    .insert_header("retry-after", "19"),
            )
            .expect(1)
            .mount(&server)
            .await;

        let (settlements, _) =
            deliver_sync_outbox_records(&client, "token", vec![delivery_record(1, "session-a")])
                .await;
        assert!(matches!(
            settlements.as_slice(),
            [astra_services::SyncOutboxDeliverySettlement::Deferred {
                error,
                retry_after: Some(retry_after),
                ..
            }] if error.contains("HTTP 500") && *retry_after == Duration::from_secs(19)
        ));
        server.verify().await;
    }

    #[tokio::test]
    async fn request_level_client_errors_remain_pending_without_reconciliation() {
        use astra_thin_client::ThinClient;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        for status in [404, 405, 410, 413, 422] {
            let server = MockServer::start().await;
            let client = ThinClient::new(&server.uri(), None).expect("thin client");
            Mock::given(method("POST"))
                .and(path("/sync/outbox/events"))
                .respond_with(ResponseTemplate::new(status).set_body_string("invalid request"))
                .expect(1)
                .mount(&server)
                .await;

            let record = delivery_record(u64::from(status), &format!("session-{status}"));
            let (settlements, _) =
                deliver_sync_outbox_records(&client, "token", vec![record]).await;
            assert!(matches!(
                settlements.as_slice(),
                [astra_services::SyncOutboxDeliverySettlement::Deferred { error, .. }]
                    if error.contains(&format!("HTTP {status}"))
            ));
            assert_eq!(
                server.received_requests().await.unwrap().len(),
                1,
                "HTTP {status} must not trigger reconciliation"
            );
            server.verify().await;
        }
    }

    #[tokio::test]
    async fn proxy_body_limit_splits_batch_without_losing_valid_records() {
        use astra_sync_protocol::{
            SyncOutboxAck, SyncOutboxBatchResponse, SyncOutboxEventBatch, SyncOutboxIngestionStatus,
        };
        use astra_thin_client::ThinClient;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/sync/outbox/events"))
            .respond_with(|request: &wiremock::Request| {
                if request.body.len() > 3_000 {
                    return ResponseTemplate::new(413);
                }
                let body: SyncOutboxEventBatch = serde_json::from_slice(&request.body).unwrap();
                let acks = body
                    .events
                    .into_iter()
                    .map(|event| {
                        SyncOutboxAck::new(
                            event["event_id"].as_str().unwrap(),
                            event["metadata"]["sync_outbox"]["payload_hash"]
                                .as_str()
                                .unwrap(),
                            SyncOutboxIngestionStatus::Created,
                        )
                    })
                    .collect();
                ResponseTemplate::new(200).set_body_json(SyncOutboxBatchResponse::new(acks, vec![]))
            })
            .expect(3)
            .mount(&server)
            .await;
        let client = ThinClient::new(&server.uri(), None).unwrap();
        let records = (1..=2)
            .map(|sequence| {
                let mut record = delivery_record(sequence, "session-a");
                record.payload = serde_json::json!({"blob": "x".repeat(2_000)});
                record
            })
            .collect::<Vec<_>>();
        let (settlements, _) = deliver_sync_outbox_records(&client, "token", records).await;
        assert!(matches!(settlements.as_slice(), [
            SyncOutboxDeliverySettlement::Ack { record_id: a, .. },
            SyncOutboxDeliverySettlement::Ack { record_id: b, .. }
        ] if a == "record-1" && b == "record-2"));
        server.verify().await;
    }

    #[tokio::test]
    async fn service_failure_stops_other_session_requests_and_preserves_retry_after() {
        use astra_thin_client::ThinClient;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        for status in [400, 429, 500, 503] {
            let server = MockServer::start().await;
            let response = if matches!(status, 400 | 500) {
                ResponseTemplate::new(status)
            } else {
                ResponseTemplate::new(status).insert_header("retry-after", "60")
            };
            Mock::given(method("POST"))
                .and(path("/sync/outbox/events"))
                .respond_with(response)
                .mount(&server)
                .await;
            let reconciliation = if status == 500 {
                ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "schema_version": 1, "acks": [], "rejections": []
                }))
            } else {
                ResponseTemplate::new(503).insert_header("retry-after", "90")
            };
            Mock::given(method("POST"))
                .and(path("/sync/outbox/events/reconcile"))
                .respond_with(reconciliation)
                .mount(&server)
                .await;
            let client = ThinClient::new(&server.uri(), None).unwrap();
            let records = (0..1_000)
                .map(|sequence| delivery_record(sequence, &format!("s-{sequence:04}")))
                .collect();
            let (settlements, access, retry_after) = deliver_sync_outbox_records_within(
                &client,
                "token",
                records,
                Instant::now() + Duration::from_secs(20),
                None,
            )
            .await;
            assert!(!access);
            assert_eq!(
                retry_after,
                Some(Duration::from_secs(match status {
                    400 | 500 => 16,
                    429 => 60,
                    _ => 90,
                }))
            );
            assert_eq!(settlements.len(), 1_000);
            assert!(
                settlements
                    .iter()
                    .all(|result| matches!(result, SyncOutboxDeliverySettlement::Deferred { .. }))
            );
            if matches!(status, 400 | 500) {
                assert!(settlements.iter().any(|result| matches!(result,
                    SyncOutboxDeliverySettlement::Deferred { retry_after: Some(delay), error, .. }
                        if *delay == super::SYNC_OUTBOX_SERVICE_RETRY_DELAY * 2 && error.contains(&format!("HTTP {status}"))
                )));
            }
            let requests = server.received_requests().await.unwrap();
            let writes = requests
                .iter()
                .filter(|request| request.url.path() == "/sync/outbox/events")
                .count();
            let reads = requests.len() - writes;
            let max_writes = if matches!(status, 400 | 500) {
                2 * super::SYNC_OUTBOX_MAX_CONCURRENT_SESSIONS - 1
            } else {
                super::SYNC_OUTBOX_MAX_CONCURRENT_SESSIONS
            };
            assert!(
                (1..=max_writes).contains(&writes),
                "{status}: {writes} writes"
            );
            assert!(
                reads <= writes,
                "{status}: {reads} reconciliations for {writes} writes"
            );
        }
    }

    #[tokio::test]
    async fn one_request_failure_does_not_pause_healthy_sessions() {
        use astra_sync_protocol::{
            SyncOutboxAck, SyncOutboxBatchResponse, SyncOutboxEventBatch, SyncOutboxIngestionStatus,
        };
        use astra_thin_client::ThinClient;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        for status in [400, 500] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/sync/outbox/events"))
                .respond_with(move |request: &wiremock::Request| {
                    let batch: SyncOutboxEventBatch =
                        serde_json::from_slice(&request.body).unwrap();
                    let event = &batch.events[0];
                    if event["session_id"] == "s-0000" {
                        return ResponseTemplate::new(status);
                    }
                    ResponseTemplate::new(200).set_body_json(SyncOutboxBatchResponse::new(
                        vec![SyncOutboxAck::new(
                            event["event_id"].as_str().unwrap(),
                            event["metadata"]["sync_outbox"]["payload_hash"]
                                .as_str()
                                .unwrap(),
                            SyncOutboxIngestionStatus::Created,
                        )],
                        vec![],
                    ))
                })
                .mount(&server)
                .await;
            Mock::given(method("POST"))
                .and(path("/sync/outbox/events/reconcile"))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "schema_version": 1, "acks": [], "rejections": []
                })))
                .expect(if status == 500 { 1 } else { 0 })
                .mount(&server)
                .await;
            let client = ThinClient::new(&server.uri(), None).unwrap();
            let records = (0..100)
                .map(|sequence| delivery_record(sequence, &format!("s-{sequence:04}")))
                .collect();
            let (settlements, access, retry) = deliver_sync_outbox_records_within(
                &client,
                "token",
                records,
                Instant::now() + Duration::from_secs(20),
                None,
            )
            .await;
            assert!(!access && retry.is_none());
            assert_eq!(
                settlements
                    .iter()
                    .filter(|result| matches!(result, SyncOutboxDeliverySettlement::Ack { .. }))
                    .count(),
                99
            );
            assert_eq!(
                settlements
                    .iter()
                    .filter(|result| matches!(
                        result,
                        SyncOutboxDeliverySettlement::Deferred { .. }
                    ))
                    .count(),
                1
            );
            server.verify().await;
        }
    }

    #[tokio::test]
    async fn reconciled_server_errors_still_honor_retry_after() {
        use astra_thin_client::ThinClient;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        for status in [500, 502, 503, 504] {
            let server = MockServer::start().await;
            let client = ThinClient::new(&server.uri(), None).unwrap();
            let records = vec![delivery_record(1, "session-a")];
            Mock::given(method("POST"))
                .and(path("/sync/outbox/events"))
                .respond_with(ResponseTemplate::new(status).insert_header("retry-after", "17"))
                .expect(1)
                .mount(&server)
                .await;
            mount_sync_outbox_reconciliation(&server, &records, &[true]).await;
            let (settlements, access, retry) = deliver_sync_outbox_records_within(
                &client,
                "token",
                records,
                Instant::now() + Duration::from_secs(20),
                None,
            )
            .await;
            assert!(!access);
            assert_eq!(retry, Some(Duration::from_secs(17)));
            assert!(matches!(
                settlements.as_slice(),
                [SyncOutboxDeliverySettlement::Ack { .. }]
            ));
            server.verify().await;
        }
    }

    #[tokio::test]
    async fn oversized_singleton_is_failed_without_a_request() {
        use astra_sync_protocol::SyncOutboxEventBatch;
        use astra_thin_client::ThinClient;
        use wiremock::MockServer;

        let server = MockServer::start().await;
        let client = ThinClient::new(&server.uri(), None).expect("thin client");
        let mut record = delivery_record(1, "session-a");
        record.payload = serde_json::json!({
            "blob": "x".repeat(super::SYNC_OUTBOX_BATCH_BODY_LIMIT_BYTES),
        });
        assert!(
            serde_json::to_vec(&SyncOutboxEventBatch::new(vec![record.delivery_event()]))
                .unwrap()
                .len()
                > super::SYNC_OUTBOX_BATCH_BODY_LIMIT_BYTES
        );

        let (settlements, _) = deliver_sync_outbox_records(&client, "token", vec![record]).await;
        assert!(matches!(
            settlements.as_slice(),
            [astra_services::SyncOutboxDeliverySettlement::Rejected { .. }]
        ));
        assert!(
            server
                .received_requests()
                .await
                .expect("recorded requests")
                .is_empty(),
            "an oversized record must fail locally instead of sending a doomed request"
        );
    }

    #[tokio::test]
    async fn singleton_lost_ack_reconciles_without_repeating_post() {
        use astra_sync_protocol::SyncOutboxEventBatch;
        use astra_thin_client::ThinClient;
        use wiremock::matchers::{body_json, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let client = ThinClient::new(&server.uri(), None).expect("thin client");
        let record = delivery_record(1, "session-a");
        let request = SyncOutboxEventBatch::new(vec![record.delivery_event()]);
        Mock::given(method("POST"))
            .and(path("/sync/outbox/events"))
            .and(body_json(serde_json::to_value(request).unwrap()))
            .respond_with(ResponseTemplate::new(500).set_body_string("gateway lost the response"))
            .expect(1)
            .mount(&server)
            .await;
        mount_sync_outbox_reconciliation(&server, std::slice::from_ref(&record), &[true]).await;

        let (settlements, _) = deliver_sync_outbox_records(&client, "token", vec![record]).await;
        assert!(
            matches!(
                settlements.as_slice(),
                [astra_services::SyncOutboxDeliverySettlement::Ack { .. }]
            ),
            "a committed record must reconcile instead of being re-posted: {settlements:?}"
        );
        server.verify().await;
        assert_one_batch_and_reconciliation_request(&server).await;
    }

    #[test]
    fn journal_ingest_retry_budget_quarantines_and_success_resets() {
        let mut budget = JournalIngestRetryBudget::default();
        for _ in 1..SYNC_OUTBOX_JOURNAL_INGEST_MAX_CONSECUTIVE_FAILURES {
            assert!(matches!(
                budget.observe_failure("session-a"),
                JournalIngestFailureDisposition::RetryAfter(_)
            ));
        }
        assert_eq!(
            budget.observe_failure("session-a"),
            JournalIngestFailureDisposition::QuarantineUntilNewHint
        );
        assert!(matches!(
            budget.observe_failure("session-a"),
            JournalIngestFailureDisposition::RetryAfter(_)
        ));
        budget.observe_success("session-a");
        assert!(matches!(
            budget.observe_failure("session-a"),
            JournalIngestFailureDisposition::RetryAfter(_)
        ));
    }

    #[serial_test::serial]
    #[test]
    fn journal_ingest_overflow_is_bounded_and_escalates_to_one_recovery_scan() {
        super::recover_mutex_lock(&SYNC_OUTBOX_JOURNAL_INGEST_OVERFLOW)
            .sessions
            .clear();
        for index in 0..SYNC_OUTBOX_JOURNAL_INGEST_OVERFLOW_CAPACITY {
            assert_eq!(
                defer_journal_ingest_hint(format!("session-{index}")),
                JournalIngestScheduleOutcome::Coalesced
            );
        }
        assert_eq!(
            defer_journal_ingest_hint("session-over-capacity".to_string()),
            JournalIngestScheduleOutcome::RecoveryScanQueued
        );
        let mut overflow = super::recover_mutex_lock(&SYNC_OUTBOX_JOURNAL_INGEST_OVERFLOW);
        assert_eq!(
            overflow.sessions.len(),
            SYNC_OUTBOX_JOURNAL_INGEST_OVERFLOW_CAPACITY
        );
        assert!(overflow.reconcile_all);
        *overflow = Default::default();
    }

    #[test]
    fn cloud_pull_result_default_not_reachable() {
        let result = CloudPullResult {
            cloud_reachable: false,
        };
        assert!(!result.cloud_reachable);
    }

    #[serial_test::serial]
    #[test]
    fn drain_schedule_guard_releases_claim_on_drop() {
        release_sync_outbox_drain_schedule();
        let guard = try_claim_sync_outbox_drain_schedule().expect("first drain claim");
        drop(guard);
        assert!(try_claim_sync_outbox_drain_schedule().is_some());
        release_sync_outbox_drain_schedule();
    }

    #[serial_test::serial]
    #[test]
    fn concurrent_drain_hint_eventually_delivers_after_the_guard_releases() {
        use wiremock::{
            Mock, MockServer, ResponseTemplate,
            matchers::{method, path},
        };

        let temp = tempfile::tempdir().unwrap();
        let _journal = ProcessJournalDirGuard::new(temp.path());
        let _credentials = crate::tests::isolate_credentials();
        let _owner = crate::cli::cli_config::cli_utils::install_cli_profile_identity_for_test(
            "sync-wake-test",
            Some("account"),
        )
        .unwrap();
        crate::cli::auth_flow::save_profile_auth_tokens(
            Some("sync-wake-test"),
            "user",
            &crate::cli::auth_flow::AuthTokenPayload {
                user_id: "account".into(),
                access_token: "test-token".into(),
                refresh_token: "test-refresh".into(),
            },
        )
        .unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap();
        let server = runtime.block_on(MockServer::start());
        temp_env::with_var("ASTRA_API_URL", Some(server.uri()), || {
            runtime.block_on(async {
                Mock::given(method("POST")).and(path("/sync/outbox/events"))
                    .respond_with(|request: &wiremock::Request| {
                        let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
                        let event = &body["events"][0];
                        ResponseTemplate::new(200).set_body_json(serde_json::json!({
                            "schema_version": 1,
                            "acks": [{"record_id": event["event_id"], "payload_hash": event["metadata"]["sync_outbox"]["payload_hash"], "ingestion_status": "created"}],
                            "rejections": []
                        }))
                    }).expect(1).mount(&server).await;
                super::clear_sync_cloud_access();
                release_sync_outbox_drain_schedule();
                release_sync_outbox_retry_wake_schedule();
                let guard = try_claim_sync_outbox_drain_schedule().unwrap();
                let store = SyncOutboxStore::local();
                store.enqueue_journal_event(JournalEvent::config_change(Some("wake-session"), "model", "test")).unwrap();
                super::schedule_sync_outbox_drain();
                assert!(super::recover_mutex_lock(&super::SYNC_OUTBOX_RETRY_WAKE).is_some());
                tokio::task::yield_now().await;
                tokio::time::advance(super::SYNC_OUTBOX_SERVICE_RETRY_DELAY).await;
                tokio::task::yield_now().await;
                assert!(super::recover_mutex_lock(&super::SYNC_OUTBOX_RETRY_WAKE).is_some(),
                    "a busy wake must schedule another wake");
                drop(guard);
                tokio::task::yield_now().await;
                tokio::time::advance(super::SYNC_OUTBOX_SERVICE_RETRY_DELAY).await;
                tokio::time::timeout(Duration::from_secs(5), async {
                    loop {
                        if store.status().unwrap().acked == 1 { break; }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                }).await.expect("busy hint must eventually deliver after the active drain releases");
                server.verify().await;
                release_sync_outbox_drain_schedule();
                release_sync_outbox_retry_wake_schedule();
            });
        });
    }

    #[serial_test::serial]
    #[test]
    fn blocked_access_stops_new_drains_and_an_existing_retry_wake() {
        use crate::cli::cli_config::cli_utils::{
            cli_owner_auth_snapshot, install_cli_profile_identity_for_test,
        };
        let _credentials = crate::tests::isolate_credentials();
        let _owner = install_cli_profile_identity_for_test("sync-test", Some("account")).unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap();
        temp_env::with_var("ASTRA_API_URL", Some("http://127.0.0.1:9"), || {
            runtime.block_on(async {
                super::clear_sync_cloud_access();
                release_sync_outbox_drain_schedule();
                release_sync_outbox_retry_wake_schedule();
                super::schedule_sync_outbox_retry_wake(Duration::from_secs(30));
                tokio::task::yield_now().await;
                let snapshot = cli_owner_auth_snapshot();
                let order = super::next_sync_observation();
                let earlier_pending = super::next_sync_observation();
                let next = super::next_sync_observation();
                super::set_sync_cloud_access_blocker(&snapshot, Some(order));
                super::set_sync_cloud_access_blocker(&snapshot, Some(next));
                super::recover_sync_cloud_access(&snapshot, Some(order));
                assert!(super::SYNC_OUTBOX_CLOUD_ACCESS.borrow().block.is_some());
                assert!(!super::sync_cloud_access_is_blocked(&snapshot));
                // A successful lookup can finish after a miss from a later backlog
                // read. Conversely, an earlier backlog may finish its lookup last.
                super::recover_sync_cloud_access(&snapshot, None);
                assert!(super::SYNC_OUTBOX_CLOUD_ACCESS.borrow().block.is_none());
                super::set_sync_cloud_access_blocker(&snapshot, Some(earlier_pending));
                assert!(super::SYNC_OUTBOX_CLOUD_ACCESS.borrow().block.is_some());
                super::block_sync_cloud_access(&snapshot);
                super::recover_sync_cloud_access(&snapshot, None);
                let rejected = super::SYNC_OUTBOX_CLOUD_ACCESS
                    .borrow()
                    .block
                    .clone()
                    .unwrap();
                super::set_sync_cloud_access_blocker(&snapshot, Some(next));
                assert!(rejected.current_message().is_some());
                assert!(super::sync_cloud_access_is_blocked(&snapshot));
                // An overlapping drain that already reached delivery may report a late 503.
                super::SYNC_OUTBOX_NOTICES.publish_delivery(
                    &snapshot,
                    None,
                    &SyncOutboxDrainReport {
                        failed: 1,
                        ..Default::default()
                    },
                );
                assert!(
                    !super::SYNC_OUTBOX_NOTICES
                        .observed(&snapshot.owner_scope)
                        .unwrap()
                        .state
                        .retrying
                );

                super::schedule_sync_outbox_drain();
                drop(
                    try_claim_sync_outbox_drain_schedule()
                        .expect("blocked hint must not schedule a drain"),
                );
                tokio::time::advance(Duration::from_secs(30)).await;
                tokio::task::yield_now().await;
                assert!(super::recover_mutex_lock(&super::SYNC_OUTBOX_RETRY_WAKE).is_none());
                drop(
                    try_claim_sync_outbox_drain_schedule()
                        .expect("old wake must not schedule a drain"),
                );
                super::clear_sync_cloud_access();
                assert!(!super::sync_cloud_access_is_blocked(&snapshot));
                assert!(rejected.current_message().is_none());
                // A pre-login lookup may finish after explicit sign-in but before a new drain.
                super::set_sync_cloud_access_blocker(&snapshot, Some(next));
                assert!(super::SYNC_OUTBOX_CLOUD_ACCESS.borrow().block.is_none());
            });
        });
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn late_token_miss_cannot_reopen_settled_work_but_a_new_enqueue_can_warn() {
        use crate::cli::auth_flow::{AuthTokenPayload, save_profile_auth_tokens};
        use crate::cli::cli_config::cli_utils::{
            cli_owner_auth_snapshot, credentials_path, install_cli_profile_identity_for_test,
        };
        let dir = tempfile::tempdir().unwrap();
        let _journal = ProcessJournalDirGuard::new(dir.path());
        let _credentials = crate::tests::isolate_credentials();
        let _env = crate::test_utils::ProcessEnvGuard::remove("ASTRA_API_URL");
        unsafe { crate::test_utils::set_var_serial("ASTRA_API_URL", "http://127.0.0.1:9") };
        let _identity =
            install_cli_profile_identity_for_test("sync-test", Some("account")).unwrap();
        save_profile_auth_tokens(
            Some("sync-test"),
            "user",
            &AuthTokenPayload {
                user_id: "account".into(),
                access_token: "test".into(),
                refresh_token: "test".into(),
            },
        )
        .unwrap();
        let auth = cli_owner_auth_snapshot();
        let held = auth.legacy_binding.as_ref().unwrap().pair.lock().await;
        let path = credentials_path();
        std::fs::remove_file(&path).unwrap();
        std::fs::create_dir(&path).unwrap(); // A transient read error preserves the login binding.
        super::clear_sync_cloud_access();
        let mut notices = super::subscribe_sync_cloud_access();
        let store = SyncOutboxStore::local();
        let delivery = super::subscribe_sync_outbox_notices();
        let empty = super::try_drain_sync_outbox_for_snapshot(10, &auth).await;
        assert!(empty.status_read && empty.remaining_unconfirmed == 0);
        assert!(!delivery.receiver.has_changed().unwrap());
        assert!(!notices.has_changed().unwrap());
        let enqueue = |value| {
            store
                .enqueue_journal_event(JournalEvent::config_change(Some("peer"), "model", value))
                .unwrap()
        };
        enqueue("old");
        let slow = super::start_drain_waiting_for_token(auth.clone()).await;
        let old = store.ready_records(1).unwrap().pop().unwrap();
        store
            .acknowledge(&old.record_id, Some(&old.payload_hash))
            .unwrap();
        assert_eq!(
            super::try_drain_sync_outbox_for_snapshot(10, &auth)
                .await
                .remaining_unconfirmed,
            0
        );
        drop(held);
        assert_eq!(
            slow.await.unwrap().blocker,
            Some(super::SyncOutboxDrainBlocker::MissingAccessToken)
        );
        assert!(!notices.has_changed().unwrap());
        enqueue("new");
        assert_eq!(
            super::try_drain_sync_outbox_for_snapshot(10, &auth)
                .await
                .blocker,
            Some(super::SyncOutboxDrainBlocker::MissingAccessToken)
        );
        assert!(
            notices
                .borrow_and_update()
                .block
                .as_ref()
                .unwrap()
                .current_message()
                .is_some()
        );
        super::clear_sync_cloud_access();
    }

    #[serial_test::serial]
    #[test]
    fn stale_drain_guard_cannot_release_a_new_owner() {
        release_sync_outbox_drain_schedule();
        let stale = try_claim_sync_outbox_drain_schedule().expect("stale drain owner");
        release_sync_outbox_drain_schedule();
        let current = try_claim_sync_outbox_drain_schedule().expect("current drain owner");

        drop(stale);

        assert!(
            try_claim_sync_outbox_drain_schedule().is_none(),
            "a stale guard must not clear another worker's ownership"
        );
        drop(current);
        assert!(try_claim_sync_outbox_drain_schedule().is_some());
        release_sync_outbox_drain_schedule();
    }

    #[serial_test::serial]
    #[test]
    fn retry_wake_guard_releases_matching_deadline_on_drop() {
        release_sync_outbox_retry_wake_schedule();
        let deadline = 123_456;
        let guard = claim_sync_outbox_retry_wake_deadline(deadline).expect("first wake claim");
        drop(guard);
        assert!(claim_sync_outbox_retry_wake_deadline(deadline).is_some());
        release_sync_outbox_retry_wake_schedule();
    }

    #[serial_test::serial]
    #[test]
    fn stale_retry_wake_guard_cannot_clear_an_earlier_replacement() {
        release_sync_outbox_retry_wake_schedule();
        let stale = claim_sync_outbox_retry_wake_deadline(200).expect("later wake claim");
        let current = claim_sync_outbox_retry_wake_deadline(100).expect("earlier replacement");

        drop(stale);

        assert!(
            claim_sync_outbox_retry_wake_deadline(150).is_none(),
            "dropping the replaced owner must preserve the earlier wake"
        );
        drop(current);
        assert!(claim_sync_outbox_retry_wake_deadline(150).is_some());
        release_sync_outbox_retry_wake_schedule();
    }

    #[serial_test::serial]
    #[test]
    fn stale_retry_wake_guard_cannot_clear_a_reused_deadline() {
        release_sync_outbox_retry_wake_schedule();
        let stale = claim_sync_outbox_retry_wake_deadline(200).unwrap();
        let earlier = claim_sync_outbox_retry_wake_deadline(100).unwrap();
        drop(earlier);
        let current = claim_sync_outbox_retry_wake_deadline(200).unwrap();
        drop(stale);
        assert!(claim_sync_outbox_retry_wake_deadline(300).is_none());
        drop(current);
        assert!(claim_sync_outbox_retry_wake_deadline(300).is_some());
        release_sync_outbox_retry_wake_schedule();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn async_outbox_boundary_keeps_runtime_responsive_during_lock_contention() {
        let temp = tempfile::tempdir().expect("tempdir");
        let lock_path = temp.path().join("outbox.lock");
        let lock = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(lock_path)
            .expect("open lock");
        lock.lock_exclusive().expect("hold outbox lock");
        let store = SyncOutboxStore::new(temp.path());
        let status_task = tokio::spawn(run_sync_outbox_io(store, |store| store.status()));

        tokio::time::timeout(Duration::from_millis(250), async {
            tokio::task::yield_now().await;
            tokio::time::sleep(Duration::from_millis(20)).await;
        })
        .await
        .expect("local file-lock contention must not block the async worker");

        lock.unlock().expect("release outbox lock");
        status_task
            .await
            .expect("join blocking status task")
            .expect("status after lock release");
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn journal_projection_establishes_durability_before_advancing_its_cursor() {
        let temp = tempfile::tempdir().expect("tempdir");
        let _guard = ProcessJournalDirGuard::new(temp.path());
        let session_id = format!("sync-projector-{}", uuid::Uuid::new_v4());
        let writer = JournalWriter::new(&session_id).expect("journal writer");
        writer
            .append_bulk_no_sync(&[JournalEvent::config_change(
                Some(&session_id),
                "model",
                "gpt-5",
            )])
            .expect("append unsynced canonical journal event");

        assert!(
            reconcile_sync_outbox_journal(&session_id)
                .await
                .expect("project journal")
        );
        let store = SyncOutboxStore::local();
        let first_offset = store
            .journal_source_offset(&session_id)
            .expect("source offset after first projection");
        assert!(first_offset > 0);
        assert_eq!(store.status().expect("outbox status").pending, 2);

        assert!(
            !reconcile_sync_outbox_journal(&session_id)
                .await
                .expect("empty source delta is a no-op")
        );

        writer
            .append_bulk_no_sync(&[JournalEvent::config_change(
                Some(&session_id),
                "mode",
                "auto",
            )])
            .expect("append second unsynced canonical event");
        assert!(
            reconcile_sync_outbox_journal(&session_id)
                .await
                .expect("project only newly appended journal bytes")
        );
        assert!(
            store
                .journal_source_offset(&session_id)
                .expect("source offset after second projection")
                > first_offset
        );
        assert_eq!(store.status().expect("outbox status").pending, 3);
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn asynchronous_journal_ingest_hint_projects_without_blocking_the_submitter() {
        let temp = tempfile::tempdir().expect("tempdir");
        let _guard = ProcessJournalDirGuard::new(temp.path());
        let session_id = format!("sync-async-{}", uuid::Uuid::new_v4());
        let writer = JournalWriter::new(&session_id).expect("journal writer");
        writer
            .append(&JournalEvent::config_change(
                Some(&session_id),
                "model",
                "gpt-5",
            ))
            .expect("append canonical event");

        let scheduled_from_blocking_turn_worker = {
            let session_id = session_id.clone();
            tokio::task::spawn_blocking(move || schedule_sync_outbox_journal_ingestion(&session_id))
                .await
                .expect("blocking turn worker should finish")
        };
        assert!(scheduled_from_blocking_turn_worker.accepted());
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if SyncOutboxStore::local()
                    .status()
                    .is_ok_and(|status| status.pending == 2)
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("background projector should flush the durable source delta");
    }

    #[test]
    fn sync_marker_logic() {
        let empty_pull = CloudPullResult {
            cloud_reachable: true,
        };
        assert!(!cloud_pull_warrants_sync_marker(&empty_pull, &[]));

        // With pref keys
        assert!(cloud_pull_warrants_sync_marker(
            &empty_pull,
            &["explain_mode".to_string()]
        ));
    }

    #[test]
    fn journal_append_decision() {
        let unreachable = CloudPullResult {
            cloud_reachable: false,
        };
        assert!(!should_append_cloud_pull_journal(
            &unreachable,
            &[],
            "startup"
        ));

        // post_login always journals if reachable
        let reachable_empty = CloudPullResult {
            cloud_reachable: true,
        };
        assert!(should_append_cloud_pull_journal(
            &reachable_empty,
            &[],
            "post_login"
        ));
    }

    #[test]
    fn settlement_report_counts_only_real_local_ack_as_acked() {
        let mut report = SyncOutboxDrainReport::default();

        record_settlement_result(
            &mut report,
            2,
            Ok(SyncOutboxSettlementReport {
                missing: 1,
                poisoned: 1,
                ..Default::default()
            }),
        );
        record_settlement_result(
            &mut report,
            1,
            Ok(SyncOutboxSettlementReport {
                acked: 1,
                ..Default::default()
            }),
        );

        assert_eq!(report.acked, 1);
        assert_eq!(report.failed, 0);
        assert_eq!(report.terminal, 2);
        assert!(report.is_incomplete());
        assert!(!report.can_retry_automatically());
    }

    #[serial_test::serial]
    #[test]
    fn drain_scheduler_allows_only_one_worker_until_released() {
        release_sync_outbox_drain_schedule();
        release_sync_outbox_retry_wake_schedule();

        let first_drain = try_claim_sync_outbox_drain_schedule().expect("first drain owner");
        assert!(try_claim_sync_outbox_drain_schedule().is_none());
        drop(first_drain);
        let second_drain = try_claim_sync_outbox_drain_schedule().expect("replacement drain owner");
        drop(second_drain);
        release_sync_outbox_drain_schedule();
        let later = claim_sync_outbox_retry_wake_deadline(200).expect("later wake");
        let earlier = claim_sync_outbox_retry_wake_deadline(100).expect("earlier wake");
        assert!(claim_sync_outbox_retry_wake_deadline(150).is_none());
        drop(later);
        drop(earlier);
        release_sync_outbox_retry_wake_schedule();
    }

    #[test]
    fn retry_delay_uses_ready_or_next_retry_after_without_user_action() {
        let mut status = SyncOutboxStatus {
            next_retry_after_unix_ms: Some(super::unix_ms().expect("time").saturating_add(10)),
            ..Default::default()
        };

        assert!(next_sync_outbox_drain_delay(&status).is_some());
        status.claimable = 1;
        assert_eq!(next_sync_outbox_drain_delay(&status), Some(Duration::ZERO));

        status.pending_high_watermark_exceeded = true;
        assert_eq!(
            next_sync_outbox_drain_delay(&status),
            Some(Duration::ZERO),
            "a healthy service must drain an existing backlog without a fixed cooldown"
        );
    }
}

#[cfg(test)]
mod notice_tests {
    use super::*;

    #[test]
    fn recovered_journal_does_not_redisplay_an_older_unrelated_failure() {
        let mut state = SyncNoticeState {
            projection_failures: 1,
            unbound_projection_failure: Some(1),
            ..Default::default()
        };
        let seen = state.clone();
        state.projection_failures = 2;
        Arc::make_mut(&mut state.failed_journals).insert(
            "durable".into(),
            JournalIncident {
                notice: 2,
                marker_end: Some(40),
                revision: 1,
            },
        );
        assert_eq!(
            state.active_incident(SyncOutboxNotice::JournalProjectionFailed {
                after: 1,
                through: 2
            }),
            Some(2)
        );
        Arc::make_mut(&mut state.failed_journals).remove("durable");
        assert_eq!(
            state.active_incident(SyncOutboxNotice::JournalProjectionFailed {
                after: 1,
                through: 2
            }),
            None
        );
        assert!(state.notices_since(&seen).is_empty());
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn coalesced_journal_warning_covers_each_unread_incident_until_display() {
        let owner = astra_services::local_owner_scope();
        let channel = SyncNoticeChannel::new();
        let mut notices = channel.subscribe();
        for (id, notice) in [("a", 1), ("b", 2)] {
            channel.update(&owner, |state| {
                state.projection_failures = notice;
                Arc::make_mut(&mut state.failed_journals).insert(
                    id.into(),
                    JournalIncident {
                        notice,
                        marker_end: Some(40),
                        revision: notice,
                    },
                );
            });
        }
        let (_, batch) = notices.recv().await.unwrap();
        assert_eq!(batch.len(), 1);
        let queued = notices.queued_warning(batch[0]).unwrap();
        channel.update(&owner, |s| {
            Arc::make_mut(&mut s.failed_journals).remove("b");
        });
        assert!(queued.message_in(&channel).is_some());
        channel.update(&owner, |s| {
            Arc::make_mut(&mut s.failed_journals).remove("a");
            s.unbound_projection_failure = Some(3);
            s.projection_failures = 3;
        });
        assert!(queued.message_in(&channel).is_none());
        let (_, next) = notices.recv().await.unwrap();
        assert!(
            notices
                .queued_warning(next[0])
                .unwrap()
                .message_in(&channel)
                .is_some()
        );
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn recovered_incidents_are_silent_before_observation_and_after_queueing() {
        let owner = astra_services::local_owner_scope();
        let channel = SyncNoticeChannel::new();
        let mut early = channel.subscribe();
        let mut late = channel.subscribe();
        let fail = || {
            channel.update(&owner, |state| {
                state.settled(&SyncOutboxDrainReport {
                    failed: 1,
                    ..Default::default()
                });
                state.blocked(SyncOutboxDrainBlocker::LocalOutboxRead);
            })
        };
        fail();
        let (_, batch) = early.recv().await.unwrap();
        assert_eq!(batch.len(), 2);
        let queued: Vec<_> = batch
            .into_iter()
            .map(|n| early.queued_warning(n).unwrap())
            .collect();
        assert!(queued.iter().all(|n| n.message_in(&channel).is_some()));
        channel.update(&owner, |state| {
            state.settled(&SyncOutboxDrainReport {
                acked: 1,
                retry_clear: true,
                ..Default::default()
            });
            state.terminal += 1;
        });
        assert_eq!(
            late.recv().await.unwrap().1,
            [SyncOutboxNotice::NewlyTerminal(1)]
        );
        assert!(queued.iter().all(|n| n.message_in(&channel).is_none()));
        fail();
        assert!(queued.iter().all(|n| n.message_in(&channel).is_none()));
        assert_eq!(
            late.recv().await.unwrap().1,
            [
                SyncOutboxNotice::Blocked(SyncOutboxDrainBlocker::LocalOutboxRead),
                SyncOutboxNotice::Retrying(1)
            ]
        );
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn unread_notices_survive_recovery_and_later_failure() {
        let _credentials = crate::tests::isolate_credentials();
        let _identity = crate::cli::cli_config::cli_utils::install_cli_profile_identity_for_test(
            "notice-lag",
            Some("notice-lag-owner"),
        )
        .unwrap();
        let owner = astra_services::local_owner_scope();
        let channel = SyncNoticeChannel::new();
        channel.update(&owner, |state| state.terminal += 99);
        let mut notices = channel.subscribe();
        let settle = |report| channel.update(&owner, |state| state.settled(&report));
        settle(SyncOutboxDrainReport {
            failed: 1,
            ..Default::default()
        });
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), notices.recv())
                .await
                .unwrap()
                .unwrap()
                .1,
            [SyncOutboxNotice::Retrying(1)]
        );

        // A partial success leaves the old incident active.
        settle(SyncOutboxDrainReport {
            acked: 1,
            ..Default::default()
        });
        settle(SyncOutboxDrainReport {
            failed: 3,
            ..Default::default()
        });
        let duplicate = tokio::time::timeout(Duration::from_millis(50), notices.recv()).await;
        assert!(
            duplicate.is_err(),
            "partial settlement emitted {duplicate:?}"
        );
        channel.update(&owner, |state| {
            state.login_pending += 1;
            state.active_login = Some(state.login_pending);
        });
        channel.update(&owner, |state| {
            state.projection_failures += 1;
            state.unbound_projection_failure = Some(state.projection_failures);
        });
        // The authoritative recovery and a distinct next failure both occur
        // while the observer cannot consume anything.
        settle(SyncOutboxDrainReport {
            acked: 1,
            retry_clear: true,
            ..Default::default()
        });
        for _ in 0..20 {
            settle(SyncOutboxDrainReport {
                retry_clear: true,
                ..Default::default()
            });
        }
        settle(SyncOutboxDrainReport {
            failed: 2,
            ..Default::default()
        });
        channel.update(&owner, |state| state.terminal += 1);
        channel.update(&owner, |state| state.terminal += 2);

        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), notices.recv())
                .await
                .unwrap(),
            Some((
                owner,
                vec![
                    SyncOutboxNotice::Retrying(2),
                    SyncOutboxNotice::NewlyTerminal(3),
                    SyncOutboxNotice::LoginSyncPending,
                    SyncOutboxNotice::JournalProjectionFailed {
                        after: 0,
                        through: 1
                    },
                ]
            ))
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(50), notices.recv())
                .await
                .is_err()
        );
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn settlement_warning_expires_when_another_drainer_empties_the_outbox() {
        let owner = astra_services::local_owner_scope();
        let channel = SyncNoticeChannel::new();
        let mut early = channel.subscribe();
        let mut late = channel.subscribe();
        let blocker = SyncOutboxDrainBlocker::LocalSettlementWrite;
        channel.update(&owner, |state| state.blocked(blocker));
        let notice = early.recv().await.unwrap().1[0];
        let queued = early.queued_warning(notice).unwrap();
        for report in [
            SyncOutboxDrainReport::default(),
            SyncOutboxDrainReport {
                retry_clear: true,
                remaining_unconfirmed: 1,
                ..Default::default()
            },
        ] {
            channel.update(&owner, |state| state.settled(&report));
            assert!(queued.message_in(&channel).is_some());
        }
        channel.update(&owner, |state| {
            state.settled(&SyncOutboxDrainReport {
                retry_clear: true,
                ..Default::default()
            });
            state.terminal += 1;
        });
        assert!(queued.message_in(&channel).is_none());
        assert_eq!(
            late.recv().await.unwrap().1,
            [SyncOutboxNotice::NewlyTerminal(1)]
        );
        channel.update(&owner, |state| state.blocked(blocker));
        assert_eq!(
            late.recv().await.unwrap().1,
            [SyncOutboxNotice::Blocked(blocker)]
        );
        assert!(queued.message_in(&channel).is_none());
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn final_empty_status_recovers_own_failed_write_without_erasing_a_newer_incident() {
        let auth = crate::cli::cli_config::cli_utils::cli_owner_auth_snapshot();
        let owner = auth.owner_scope.clone();
        let channel = SyncNoticeChannel::new();
        let mut notices = channel.subscribe();
        let blocker = SyncOutboxDrainBlocker::LocalSettlementWrite;
        channel.update(&owner, |s| s.blocked(blocker));
        let _ = notices.recv().await.unwrap();
        let observed = channel.observed(&owner);
        let mut report = SyncOutboxDrainReport {
            failed: 2,
            attempted: 2,
            blocker: Some(blocker),
            ..Default::default()
        };
        report.observe_status(&SyncOutboxStatus::default());
        assert!(!report.is_incomplete());
        assert_eq!(report.blocker, None);
        channel.publish_delivery(&auth, observed.as_ref(), &report);
        assert_eq!(channel.observed(&owner).unwrap().state.blocker, None);

        // The same older read finishes after a newer drainer reports a failure.
        channel.update(&owner, |s| s.blocked(blocker));
        channel.publish_delivery(&auth, observed.as_ref(), &report);
        assert_eq!(
            notices.recv().await.unwrap().1,
            [SyncOutboxNotice::Blocked(blocker)]
        );
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn scheduling_read_expires_only_the_incident_observed_before_io() {
        let auth = crate::cli::cli_config::cli_utils::cli_owner_auth_snapshot();
        let owner = auth.owner_scope.clone();
        let channel = SyncNoticeChannel::new();
        let mut early = channel.subscribe();
        let mut late = channel.subscribe();
        let blocker = SyncOutboxDrainBlocker::LocalSettlementWrite;
        channel.update(&owner, |s| s.blocked(blocker));
        let notice = early.recv().await.unwrap().1[0];
        let queued = early.queued_warning(notice).unwrap();
        let before = channel.0.borrow().clone().unwrap();
        let publish = |status: &SyncOutboxStatus| {
            let mut report = SyncOutboxDrainReport::default();
            report.observe_status(status);
            channel.publish_delivery(&auth, Some(&before), &report);
        };
        publish(&SyncOutboxStatus {
            in_flight: 1,
            ..Default::default()
        });
        assert!(queued.message_in(&channel).is_some());

        // A second process ACKs between the drain and its final scheduling read.
        let empty = SyncOutboxStatus::default();
        publish(&empty);
        assert_eq!(next_sync_outbox_drain_delay(&empty), None);
        assert!(queued.message_in(&channel).is_none());
        channel.update(&owner, |s| s.terminal += 1);
        assert_eq!(
            late.recv().await.unwrap().1,
            [SyncOutboxNotice::NewlyTerminal(1)]
        );

        channel.update(&owner, |s| s.blocked(blocker));
        publish(&empty);
        assert_eq!(
            late.recv().await.unwrap().1,
            [SyncOutboxNotice::Blocked(blocker)]
        );
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn only_owning_drain_recovery_rearms_local_warning() {
        let _credentials = crate::tests::isolate_credentials();
        let _identity = crate::cli::cli_config::cli_utils::install_cli_profile_identity_for_test(
            "notice-local",
            Some("notice-local-owner"),
        )
        .unwrap();
        let owner = astra_services::local_owner_scope();
        let channel = SyncNoticeChannel::new();
        let mut notices = channel.subscribe();
        let blocker = SyncOutboxDrainBlocker::LocalSettlementWrite;
        let blocked = || channel.update(&owner, |state| state.blocked(blocker));
        let expect = || Some((owner.clone(), vec![SyncOutboxNotice::Blocked(blocker)]));
        blocked();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), notices.recv())
                .await
                .unwrap(),
            expect()
        );
        let other = astra_services::OwnerScope::user("other-notice-owner").unwrap();
        let settled = SyncOutboxDrainReport {
            acked: 1,
            retry_clear: true,
            ..Default::default()
        };
        channel.update(&other, |state| state.settled(&settled));
        channel.update(&owner, |state| {
            state.settled(&SyncOutboxDrainReport::default())
        });
        blocked();
        assert!(
            tokio::time::timeout(Duration::from_millis(50), notices.recv())
                .await
                .is_err()
        );

        channel.update(&owner, |state| state.settled(&settled));
        blocked();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), notices.recv())
                .await
                .unwrap(),
            expect()
        );
    }
}
