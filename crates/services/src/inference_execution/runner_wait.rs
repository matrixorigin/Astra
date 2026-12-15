//! Bounded, read-only readiness hints. A hint never grants continuation authority:
//! callers must still claim the exact attempt transactionally in `runner`.

use crate::{ServiceError, ServiceResult};
use astra_core::SharedPool;
use astra_turn_types::runner_inference::RunnerInferenceAttemptIdentity;
use sqlx::{MySql, Row};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};
use tokio::sync::{Notify, Semaphore, watch};
use tokio_util::sync::CancellationToken;

type Key = (String, String);
const MAX_WAITERS: usize = 1024;
const MAX_WAITERS_PER_USER: usize = 128;
const MAX_CANCELLATIONS_PER_USER: usize = 4;
const READ_BATCH_SIZE: usize = 128;
const REMOTE_EXECUTION_POLL: Duration = Duration::from_secs(3);
const RELAY_RECOVERY_INTERVAL: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunnerReadiness {
    Waiting,
    Executing(tokio::time::Instant),
    Ready,
    Unavailable,
    DeliveryUnknown,
}

#[derive(Debug)]
struct Waiter {
    readiness: watch::Sender<RunnerReadiness>,
    // Only this pod's socket handler can set this hint. It schedules recovery
    // reads; it cannot extend a deadline or prove that a result exists.
    local_socket: Option<CancellationToken>,
    // An authenticated relay is only a scheduling hint. A slow safety poll
    // also covers a connection that becomes silently partitioned.
    relay: Option<CancellationToken>,
    next_remote_poll: Option<tokio::time::Instant>,
    fixed_deadline: Option<tokio::time::Instant>,
}

impl Waiter {
    fn observe_execution(&self, expires: tokio::time::Instant) {
        self.readiness.send_if_modified(|previous| {
            if matches!(*previous, RunnerReadiness::Executing(last) if expires <= last + Duration::from_secs(1)) {
                return false;
            }
            *previous = RunnerReadiness::Executing(expires);
            true
        });
    }

    fn note_poll(&mut self, at: tokio::time::Instant) {
        // Preserve a prompt first observation for short requests before
        // switching to the existing lower-frequency recovery interval.
        let next = if self.next_remote_poll.is_none()
            && matches!(*self.readiness.borrow(), RunnerReadiness::Waiting)
        {
            Duration::from_millis(500)
        } else {
            REMOTE_EXECUTION_POLL
        };
        if self
            .local_socket
            .as_ref()
            .is_some_and(CancellationToken::is_cancelled)
        {
            self.local_socket = None;
        }
        if self
            .relay
            .as_ref()
            .is_some_and(CancellationToken::is_cancelled)
        {
            self.relay = None;
        }
        self.next_remote_poll = Some(at + next);
    }

    fn observe_polled_execution(
        &mut self,
        at: tokio::time::Instant,
        expires: tokio::time::Instant,
    ) {
        self.observe_execution(expires);
        self.note_poll(at);
    }

    fn poll_due(&self, now: tokio::time::Instant, relay_recovery: bool) -> bool {
        let RunnerReadiness::Executing(expires) = *self.readiness.borrow() else {
            return self.next_remote_poll.is_none_or(|next| now >= next)
                || self
                    .fixed_deadline
                    .is_some_and(|deadline| deadline <= now + Duration::from_secs(2))
                || self
                    .local_socket
                    .as_ref()
                    .is_some_and(CancellationToken::is_cancelled)
                || self
                    .relay
                    .as_ref()
                    .is_some_and(CancellationToken::is_cancelled);
        };
        let recover_by = self
            .fixed_deadline
            .map_or(expires, |deadline| deadline.min(expires));
        let disconnected = match (&self.local_socket, &self.relay) {
            (Some(socket), _) => socket.is_cancelled(),
            (None, Some(relay)) => relay.is_cancelled() || relay_recovery,
            (None, None) => self.next_remote_poll.is_none_or(|next| now >= next),
        };
        disconnected || recover_by <= now + Duration::from_secs(2)
    }
}

#[derive(Default, Debug)]
struct State {
    running: bool,
    waiters: HashMap<Key, Waiter>,
    // Each observer owns one reservation; cancellation can retain that same
    // slot after stopping observation.
    reservations: HashMap<String, UserReservations>,
}

#[derive(Default, Debug)]
struct UserReservations {
    count: usize,
    cancellation_capacity: Option<Arc<Semaphore>>,
}

impl State {
    fn due_keys(&self, now: tokio::time::Instant, relay_recovery: bool) -> Vec<Key> {
        self.waiters
            .iter()
            .filter(|(_, waiter)| waiter.poll_due(now, relay_recovery))
            .map(|(key, _)| key.clone())
            .collect()
    }
}

#[derive(Default)]
pub struct RunnerContinuationWaiters {
    state: Mutex<State>,
    wakeup: Notify,
    // A coordinator belongs to one AppState database. Never let an accidental
    // cross-pool reuse turn an identically named attempt into a readiness hint.
    pool: OnceLock<SharedPool>,
}

impl std::fmt::Debug for RunnerContinuationWaiters {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RunnerContinuationWaiters")
            .finish_non_exhaustive()
    }
}

#[must_use = "reserve result observation before authorizing a provider request"]
pub struct RunnerReadinessReservation {
    owner: Arc<RunnerContinuationWaiters>,
    user_id: String,
    readiness: Option<watch::Receiver<RunnerReadiness>>,
}

impl Drop for RunnerReadinessReservation {
    fn drop(&mut self) {
        self.stop_observing();
        let mut state = self
            .owner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(user) = state.reservations.get_mut(&self.user_id) {
            user.count -= 1;
            if user.count == 0 {
                state.reservations.remove(&self.user_id);
            }
        }
    }
}

impl RunnerReadinessReservation {
    /// Share exceptional cancellation capacity among this user's live slots.
    /// Create it only when a cancellation actually needs database recovery.
    pub fn cancellation_capacity(&self) -> Arc<Semaphore> {
        let mut state = self
            .owner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state
            .reservations
            .get_mut(&self.user_id)
            .expect("live Runner reservation has an owner")
            .cancellation_capacity
            .get_or_insert_with(|| Arc::new(Semaphore::new(MAX_CANCELLATIONS_PER_USER)))
            .clone()
    }

    pub fn subscribe(
        &mut self,
        identity: &RunnerInferenceAttemptIdentity,
        fixed_deadline: Option<tokio::time::Instant>,
    ) -> ServiceResult<()> {
        if identity.user_id != self.user_id || self.readiness.is_some() {
            return Err(ServiceError::invalid(
                "Runner readiness reservation owner mismatch or already subscribed",
            ));
        }
        let pool = self
            .owner
            .pool
            .get()
            .ok_or_else(|| ServiceError::internal("Runner readiness database is not bound"))?
            .clone();
        let key = (
            self.user_id.clone(),
            identity.attempt_id.as_str().to_owned(),
        );
        let mut state = self
            .owner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(waiter) = state.waiters.get_mut(&key) {
            if let Some(deadline) = fixed_deadline {
                waiter.fixed_deadline = Some(
                    waiter
                        .fixed_deadline
                        .map_or(deadline, |existing| existing.min(deadline)),
                );
            }
            self.readiness = Some(waiter.readiness.subscribe());
            return Ok(());
        }
        let (sender, receiver) = watch::channel(RunnerReadiness::Waiting);
        state.waiters.insert(
            key,
            Waiter {
                readiness: sender,
                local_socket: None,
                relay: None,
                next_remote_poll: None,
                fixed_deadline,
            },
        );
        if !state.running {
            state.running = true;
            let owner = self.owner.clone();
            tokio::spawn(async move {
                owner.run(pool).await;
            });
        }
        self.owner.notify();
        self.readiness = Some(receiver);
        Ok(())
    }

    pub fn current(&mut self) -> RunnerReadiness {
        *self
            .readiness
            .as_mut()
            .expect("Runner readiness not subscribed")
            .borrow_and_update()
    }

    pub async fn changed(&mut self) -> Result<(), watch::error::RecvError> {
        self.readiness
            .as_mut()
            .expect("Runner readiness not subscribed")
            .changed()
            .await
    }

    /// Release result observation while retaining the bounded admission slot.
    pub fn stop_observing(&mut self) {
        self.readiness = None;
    }
}

impl RunnerContinuationWaiters {
    pub fn note_relay(
        &self,
        identity: &RunnerInferenceAttemptIdentity,
        lifetime: CancellationToken,
    ) {
        let key = (
            identity.user_id.clone(),
            identity.attempt_id.as_str().to_owned(),
        );
        if let Some(waiter) = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .waiters
            .get_mut(&key)
        {
            waiter.relay = Some(lifetime);
        }
    }

    /// Publish only after terminal custody committed. The Run still loads and
    /// validates the exact attempt. A remote/missed notification uses poll_batch.
    pub fn terminal_committed(&self, identity: &RunnerInferenceAttemptIdentity) {
        let key = (
            identity.user_id.clone(),
            identity.attempt_id.as_str().to_owned(),
        );
        if let Some(sender) = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .waiters
            .remove(&key)
        {
            let _ = sender.readiness.send(RunnerReadiness::Ready);
        }
    }

    /// Publish the committed execution observation with its exact socket lifetime.
    /// Missing evidence restores durable recovery without declaring a terminal.
    pub fn note_local_execution(
        &self,
        identity: &RunnerInferenceAttemptIdentity,
        observation: Option<(tokio::time::Instant, CancellationToken)>,
    ) {
        let key = (
            identity.user_id.clone(),
            identity.attempt_id.as_str().to_owned(),
        );
        if let Some(waiter) = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .waiters
            .get_mut(&key)
        {
            if let Some((expires, disconnected)) = observation {
                waiter.local_socket = Some(disconnected);
                waiter.observe_execution(expires);
            } else {
                waiter.local_socket = None;
                waiter.next_remote_poll = None;
                self.notify();
            }
        }
    }

    pub fn notify(&self) {
        self.wakeup.notify_one();
    }

    pub fn reserve(
        self: &Arc<Self>,
        pool: &SharedPool,
        user_id: &str,
    ) -> ServiceResult<RunnerReadinessReservation> {
        let bound = self.pool.get_or_init(|| pool.clone());
        if !std::ptr::eq(bound.get(), pool.get()) {
            return Err(ServiceError::invalid(
                "Runner readiness coordinator belongs to another database pool",
            ));
        }
        self.reserve_for(user_id)
    }

    fn reserve_for(self: &Arc<Self>, user_id: &str) -> ServiceResult<RunnerReadinessReservation> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state
            .waiters
            .retain(|_, sender| sender.readiness.receiver_count() > 0);
        if state
            .reservations
            .values()
            .map(|user| user.count)
            .sum::<usize>()
            >= MAX_WAITERS
            || state.reservations.get(user_id).map_or(0, |user| user.count) >= MAX_WAITERS_PER_USER
        {
            return Err(ServiceError::new(
                crate::ServiceErrorKind::ConflictTransient,
                "Runner readiness waiter capacity exhausted",
            ));
        }
        state
            .reservations
            .entry(user_id.to_owned())
            .or_default()
            .count += 1;
        Ok(RunnerReadinessReservation {
            owner: self.clone(),
            user_id: user_id.to_owned(),
            readiness: None,
        })
    }

    async fn run(self: Arc<Self>, pool: SharedPool) {
        let mut next_relay_recovery = tokio::time::Instant::now() + RELAY_RECOVERY_INTERVAL;
        loop {
            let now = tokio::time::Instant::now();
            let relay_recovery = now >= next_relay_recovery;
            if relay_recovery {
                next_relay_recovery = now + RELAY_RECOVERY_INTERVAL;
            }
            let keys = {
                let mut state = self
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                state
                    .waiters
                    .retain(|_, sender| sender.readiness.receiver_count() > 0);
                if state.waiters.is_empty() {
                    // Subscription and the idle transition share the same lock.
                    state.running = false;
                    return;
                }
                state.due_keys(now, relay_recovery)
            };
            let poll_started = tokio::time::Instant::now();
            for batch in keys.chunks(READ_BATCH_SIZE) {
                match tokio::time::timeout(Duration::from_secs(2), poll_batch(&pool, batch)).await {
                    Ok(Ok(ready)) => {
                        let observed_at = tokio::time::Instant::now();
                        let mut state = self
                            .state
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        for key in batch {
                            let readiness = ready
                                .get(key)
                                .copied()
                                .unwrap_or(RunnerReadiness::Unavailable);
                            match readiness {
                                RunnerReadiness::Executing(now) => {
                                    if let Some(sender) = state.waiters.get_mut(key) {
                                        sender.observe_polled_execution(observed_at, now);
                                    }
                                }
                                RunnerReadiness::Waiting => {
                                    if let Some(sender) = state.waiters.get_mut(key) {
                                        sender.note_poll(observed_at);
                                    }
                                }
                                RunnerReadiness::Ready
                                | RunnerReadiness::Unavailable
                                | RunnerReadiness::DeliveryUnknown => {
                                    if let Some(sender) = state.waiters.remove(key) {
                                        let _ = sender.readiness.send(readiness);
                                    }
                                }
                            }
                        }
                    }
                    // A transient storage failure is not terminal evidence.
                    // Keep the bounded subscriptions until their caller deadline.
                    Ok(Err(_)) | Err(_) => {
                        // One failed query is enough evidence for this pass;
                        // avoid amplifying a database outage across all batches.
                        tracing::debug!(
                            batch_size = batch.len(),
                            "Runner readiness observation unavailable; retained until caller deadline"
                        );
                        break;
                    }
                }
            }
            // Coalesce notification storms. Regardless of connected users,
            // no coordinator issues more than 20 batched observation passes/s.
            tokio::time::sleep_until(poll_started + Duration::from_millis(50)).await;
            tokio::select! {
                _ = self.wakeup.notified() => {},
                _ = tokio::time::sleep(Duration::from_millis(500)) => {},
            }
        }
    }
}

async fn poll_batch(
    pool: &SharedPool,
    keys: &[Key],
) -> Result<HashMap<Key, RunnerReadiness>, sqlx::Error> {
    let observation_started = tokio::time::Instant::now();
    let mut query = sqlx::QueryBuilder::<MySql>::new(
        "SELECT a.user_id, a.attempt_id, a.runner_terminal_hash,
         a.runner_terminal_conflict, a.runner_capacity_retired_at IS NOT NULL AS retired,
         IF(a.runner_cancel_requested_at IS NULL,
             TIMESTAMPDIFF(MICROSECOND, NOW(6),
                 DATE_ADD(a.runner_execution_observed_at, INTERVAL 60 SECOND)),
             NULL) AS observation_remaining_us
         FROM inference_provider_attempts a WHERE ",
    );
    let mut where_clause = query.separated(" OR ");
    for (user, attempt) in keys {
        where_clause
            .push("(a.user_id = ")
            .push_bind_unseparated(user)
            .push_unseparated(" AND a.attempt_id = ")
            .push_bind_unseparated(attempt)
            .push_unseparated(")");
    }
    let rows = query.build().fetch_all(pool.get()).await?;
    rows.iter()
        .map(|row| {
            let readiness = if row.try_get::<bool, _>("runner_terminal_conflict")? {
                RunnerReadiness::Unavailable
            } else if row
                .try_get::<Option<String>, _>("runner_terminal_hash")?
                .is_some()
            {
                RunnerReadiness::Ready
            } else if row.try_get::<bool, _>("retired")? {
                RunnerReadiness::DeliveryUnknown
            } else if let Some(remaining) =
                row.try_get::<Option<i64>, _>("observation_remaining_us")?
                && remaining > 0
            {
                RunnerReadiness::Executing(
                    observation_started + Duration::from_micros((remaining as u64).min(60_000_000)),
                )
            } else {
                RunnerReadiness::Waiting
            };
            Ok((
                (row.try_get("user_id")?, row.try_get("attempt_id")?),
                readiness,
            ))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn same_pod_fixed_and_rolling_waiters_use_custody_wakeup_with_bounded_recovery() {
        let now = tokio::time::Instant::now();
        let (readiness, _rx) = watch::channel(RunnerReadiness::Waiting);
        let socket = CancellationToken::new();
        let mut waiter = Waiter {
            readiness,
            local_socket: Some(socket.clone()),
            relay: None,
            next_remote_poll: None,
            fixed_deadline: None,
        };
        assert!(waiter.poll_due(now, false));
        let expires = now + Duration::from_secs(60);
        waiter
            .readiness
            .send_replace(RunnerReadiness::Executing(expires));
        for deadline in [None, Some(now + Duration::from_secs(15))] {
            waiter.fixed_deadline = deadline;
            let reads = (0..19)
                .filter(|tick| waiter.poll_due(now + Duration::from_millis(550 * tick), false))
                .count();
            assert_eq!(reads, 0);
            assert!(waiter.poll_due(deadline.unwrap_or(expires) - Duration::from_secs(2), false));
        }
        socket.cancel();
        assert!(waiter.poll_due(now, false));
        waiter.local_socket = None;
        assert!(waiter.poll_due(now, false));
        waiter.observe_polled_execution(now, expires);
        assert!(!waiter.poll_due(now + Duration::from_millis(550), false));
        assert!(waiter.poll_due(now + REMOTE_EXECUTION_POLL, false));
    }

    #[test]
    fn readiness_select_budget_for_full_local_and_remote_batches() {
        let now = tokio::time::Instant::now();
        let expires = now + Duration::from_secs(60);
        let fixed = now + Duration::from_secs(15);
        let mut state = State::default();
        let socket = CancellationToken::new();
        let relay = CancellationToken::new();
        let (readiness, _rx) = watch::channel(RunnerReadiness::Executing(expires));
        for id in 0..MAX_WAITERS {
            state.waiters.insert(
                (
                    format!("user-{}", id / MAX_WAITERS_PER_USER),
                    id.to_string(),
                ),
                Waiter {
                    readiness: readiness.clone(),
                    local_socket: (id % 2 == 0).then(|| socket.clone()),
                    relay: (id % 2 != 0).then(|| relay.clone()),
                    next_remote_poll: None,
                    fixed_deadline: (id % 4 == 0).then_some(fixed),
                },
            );
        }
        let batches = |at, recovery| state.due_keys(at, recovery).chunks(READ_BATCH_SIZE).count();
        assert_eq!(
            (0..19)
                .map(|tick| batches(now + Duration::from_millis(tick * 550), false))
                .sum::<usize>(),
            0
        );
        assert_eq!(batches(now, true), 4, "remote safety poll stays batched");
        assert_eq!(batches(fixed - Duration::from_secs(2), false), 2);
        assert_eq!(batches(expires - Duration::from_secs(2), false), 8);
        relay.cancel();
        assert_eq!(batches(now, false), 4);
        socket.cancel();
        assert_eq!(batches(now, false), 8);
    }

    #[test]
    fn thousand_remote_executions_use_one_batched_safety_pass_per_interval() {
        let now = tokio::time::Instant::now();
        let (readiness, _rx) =
            watch::channel(RunnerReadiness::Executing(now + Duration::from_secs(60)));
        let relay = CancellationToken::new();
        let mut state = State::default();
        for id in 0..1000 {
            state.waiters.insert(
                (format!("user-{id}"), "attempt".into()),
                Waiter {
                    readiness: readiness.clone(),
                    local_socket: None,
                    relay: Some(relay.clone()),
                    next_remote_poll: None,
                    fixed_deadline: None,
                },
            );
        }
        let batches: usize = (0..20)
            .map(|tick| {
                let elapsed = Duration::from_millis(tick * 550);
                state
                    .due_keys(now + elapsed, elapsed >= RELAY_RECOVERY_INTERVAL)
                    .chunks(READ_BATCH_SIZE)
                    .count()
            })
            .sum();
        assert_eq!(batches, 8);

        // A lost relay triggers one immediate observation, then falls back to
        // the existing bounded remote poll rather than querying every tick.
        relay.cancel();
        assert_eq!(state.due_keys(now, false).len(), 1000);
        for waiter in state.waiters.values_mut() {
            waiter.observe_polled_execution(now, now + Duration::from_secs(60));
        }
        let mut fallback_batches = 0;
        for tick in 1..=19 {
            let at = now + Duration::from_millis(tick * 550);
            let due = state.due_keys(at, false);
            fallback_batches += due.chunks(READ_BATCH_SIZE).count();
            for key in due {
                state
                    .waiters
                    .get_mut(&key)
                    .unwrap()
                    .observe_polled_execution(at, now + Duration::from_secs(60));
            }
        }
        assert_eq!(fallback_batches, 24);
    }

    #[test]
    fn waiting_attempts_are_batched_and_relay_loss_remains_prompt() {
        let now = tokio::time::Instant::now();
        let (readiness, _receiver) = watch::channel(RunnerReadiness::Waiting);
        let mut state = State::default();
        for id in 0..1000 {
            state.waiters.insert(
                (format!("user-{id}"), "attempt".into()),
                Waiter {
                    readiness: readiness.clone(),
                    local_socket: None,
                    relay: None,
                    next_remote_poll: None,
                    fixed_deadline: None,
                },
            );
        }
        let mut batches = 0;
        for tick in 0..20 {
            let at = now + Duration::from_millis(tick * 550);
            let due = state.due_keys(at, false);
            if tick == 1 {
                assert_eq!(due.len(), 1000, "short requests get a prompt follow-up");
            }
            batches += due.chunks(READ_BATCH_SIZE).count();
            for key in due {
                state.waiters.get_mut(&key).unwrap().note_poll(at);
            }
        }
        assert_eq!(batches, 40);

        let relay = CancellationToken::new();
        let waiter = state
            .waiters
            .get_mut(&("user-0".into(), "attempt".into()))
            .unwrap();
        waiter.relay = Some(relay.clone());
        let at = now + Duration::from_secs(11);
        assert!(!waiter.poll_due(at, false));
        relay.cancel();
        assert!(waiter.poll_due(at, false));
        waiter.note_poll(at);
        assert!(!waiter.poll_due(at + Duration::from_millis(550), false));
        waiter.fixed_deadline = Some(at + Duration::from_secs(2));
        assert!(
            waiter.poll_due(at, false),
            "recover before a fixed deadline"
        );
        waiter.fixed_deadline = None;
        waiter.observe_execution(at + Duration::from_secs(60));
        assert!(matches!(
            *waiter.readiness.borrow(),
            RunnerReadiness::Executing(_)
        ));
    }

    #[test]
    fn runner_waiter_reservations_bound_each_user_and_release_on_drop() {
        let owner = Arc::new(RunnerContinuationWaiters::default());
        let mut alice = (0..MAX_WAITERS_PER_USER)
            .map(|_| owner.reserve_for("alice").unwrap())
            .collect::<Vec<_>>();
        let alice_capacity = alice[0].cancellation_capacity();
        assert_eq!(alice_capacity.available_permits(), 4);
        assert!(Arc::ptr_eq(
            &alice_capacity,
            &alice[1].cancellation_capacity()
        ));
        assert!(owner.reserve_for("alice").is_err());
        let (sender, receiver) = watch::channel(RunnerReadiness::Waiting);
        alice.last_mut().unwrap().readiness = Some(receiver);
        alice.last_mut().unwrap().stop_observing();
        assert_eq!(sender.receiver_count(), 0);
        assert!(
            owner.reserve_for("alice").is_err(),
            "the retained cancellation still owns its slot"
        );
        let bob = owner.reserve_for("bob").unwrap();
        assert!(!Arc::ptr_eq(&alice_capacity, &bob.cancellation_capacity()));
        drop(alice.pop());
        let replacement = owner.reserve_for("alice").unwrap();
        drop((alice, replacement, bob));
        assert!(owner.state.lock().unwrap().reservations.is_empty());
        let next = owner.reserve_for("alice").unwrap();
        assert!(!Arc::ptr_eq(&alice_capacity, &next.cancellation_capacity()));
    }

    #[test]
    fn runner_waiter_global_capacity_and_cancelled_subscriptions_are_bounded() {
        let owner = Arc::new(RunnerContinuationWaiters::default());
        let held = (0..MAX_WAITERS)
            .map(|index| {
                owner
                    .reserve_for(&format!("user-{}", index / MAX_WAITERS_PER_USER))
                    .unwrap()
            })
            .collect::<Vec<_>>();
        assert!(owner.reserve_for("new-user").is_err());
        drop(held);
        let (sender, receiver) = watch::channel(RunnerReadiness::Waiting);
        owner.state.lock().unwrap().waiters.insert(
            ("alice".into(), "old-attempt".into()),
            Waiter {
                readiness: sender,
                local_socket: None,
                relay: None,
                next_remote_poll: None,
                fixed_deadline: None,
            },
        );
        drop(receiver);
        let reservation = owner.reserve_for("bob").unwrap();
        assert!(owner.state.lock().unwrap().waiters.is_empty());
        drop(reservation);
    }
}
