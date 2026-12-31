//! Opt-in, bounded measurements for individual ingestion deliveries.
//!
//! A delivery reserves report-channel capacity before observation starts. The
//! reservation remains held until the delivery reaches a terminal state, so
//! active observations and unread reports share one strict bound.

use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::session_journal::RunCoverage;
use astra_core::sync_poison::recover_mutex_lock;
use tokio::sync::mpsc;

/// Opaque caller-provided key correlating a delivery with its terminal report.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct IngestionDeliveryKey(pub u64);

/// Why an ingestion delivery was rejected before durable commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IngestionRejectionReason {
    TelemetryHeadroom,
    Serialization,
    ResidentLimit,
    DeferredLimit,
    ChannelClosed,
    NoRuntime,
    IdentityCollision,
    SessionAdmission,
}

/// Why the durable outcome of an ingestion delivery is unknown.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IngestionUnknownReason {
    AdmissionAfterUncertainCommit,
    DeliveryDropped,
    ShutdownUnresolved,
}

/// The terminal outcome observed for one ingestion delivery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IngestionDeliveryTerminal {
    CommittedInserted,
    CommittedReplayed,
    Rejected(IngestionRejectionReason),
    Unknown(IngestionUnknownReason),
}

/// A process-local phase in the ingestion delivery path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IngestionMeasurementPhase {
    Submitted,
    ResidentAdmitted,
    Deferred,
    ChannelAccepted,
    WorkerReceived,
    Dispatched,
}

/// Timing and retry progress captured for one ingestion delivery.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IngestionDeliveryProgress {
    pub submitted_at: Option<Instant>,
    pub resident_admitted_at: Option<Instant>,
    pub deferred_at: Option<Instant>,
    pub channel_accepted_at: Option<Instant>,
    pub worker_received_at: Option<Instant>,
    pub first_dispatched_at: Option<Instant>,
    pub attempt_count: u64,
    pub limiter_wait: Duration,
    pub pool_wait: Duration,
    pub transaction_time: Duration,
    pub commit_was_uncertain: bool,
}

/// The terminal report for one observed ingestion delivery.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngestionDeliveryReport {
    pub key: IngestionDeliveryKey,
    pub terminal: IngestionDeliveryTerminal,
    pub terminal_at: Instant,
    pub progress: IngestionDeliveryProgress,
}

/// A non-blocking producer for opt-in ingestion delivery measurements.
#[derive(Clone, Debug)]
pub struct IngestionMeasurementSink {
    tx: mpsc::Sender<IngestionDeliveryReport>,
}

impl IngestionMeasurementSink {
    /// Create a sink and receiver sharing a bounded terminal-report channel.
    ///
    /// As with [`mpsc::channel`], `capacity` must be greater than zero.
    pub fn bounded(capacity: usize) -> (Self, IngestionMeasurementReceiver) {
        let (tx, rx) = mpsc::channel(capacity);
        (Self { tx }, rx)
    }

    /// Start observing one delivery without waiting for report capacity.
    pub fn try_start(
        &self,
        key: IngestionDeliveryKey,
    ) -> Result<(IngestionDeliveryToken, IngestionDeliveryProbe), MeasurementUnavailable> {
        let permit = match self.tx.clone().try_reserve_owned() {
            Ok(permit) => permit,
            Err(mpsc::error::TrySendError::Full(_)) => {
                return Err(MeasurementUnavailable::Full);
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                return Err(MeasurementUnavailable::Closed);
            }
        };

        let measurement = Arc::new(Mutex::new(Measurement {
            key,
            permit: Some(permit),
            progress: IngestionDeliveryProgress::default(),
        }));
        let observation = Arc::new(DeliveryGuard {
            target: DeliveryTarget::Measured(Arc::clone(&measurement)),
            commit: Mutex::default(),
        });
        Ok((
            IngestionDeliveryToken { observation },
            IngestionDeliveryProbe { measurement },
        ))
    }
}

/// Receives terminal reports from an [`IngestionMeasurementSink`].
pub type IngestionMeasurementReceiver = mpsc::Receiver<IngestionDeliveryReport>;

/// Failure to reserve bounded measurement capacity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MeasurementUnavailable {
    Full,
    Closed,
}

/// Non-clone handoff proving that one delivery owns a measurement reservation.
pub struct IngestionDeliveryToken {
    observation: Arc<DeliveryGuard>,
}

impl fmt::Debug for IngestionDeliveryToken {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("IngestionDeliveryToken")
            .finish_non_exhaustive()
    }
}

impl IngestionDeliveryToken {
    pub(super) fn into_observation(self) -> Arc<DeliveryGuard> {
        self.observation
    }
}

/// Read-only access to live delivery progress.
pub struct IngestionDeliveryProbe {
    measurement: Arc<Mutex<Measurement>>,
}

impl fmt::Debug for IngestionDeliveryProbe {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("IngestionDeliveryProbe")
            .field("progress", &self.snapshot())
            .finish()
    }
}

impl IngestionDeliveryProbe {
    pub fn snapshot(&self) -> IngestionDeliveryProgress {
        recover_mutex_lock(&self.measurement).progress.clone()
    }
}

// Both consumers observe the same commit and cancellation boundaries. Only
// explicitly measured deliveries allocate a timeline and reserve a report.
enum DeliveryTarget {
    Run(Arc<RunCoverage>),
    Measured(Arc<Mutex<Measurement>>),
}

struct Measurement {
    key: IngestionDeliveryKey,
    progress: IngestionDeliveryProgress,
    permit: Option<mpsc::OwnedPermit<IngestionDeliveryReport>>,
}

#[derive(Default)]
struct CommitState {
    in_progress: bool,
    uncertain: bool,
    finished: bool,
}

pub(super) struct DeliveryGuard {
    target: DeliveryTarget,
    commit: Mutex<CommitState>,
}

impl DeliveryGuard {
    pub(super) fn for_run(coverage: Arc<RunCoverage>) -> Self {
        Self {
            target: DeliveryTarget::Run(coverage),
            commit: Mutex::default(),
        }
    }

    pub(super) fn coverage(&self) -> Option<&RunCoverage> {
        match &self.target {
            DeliveryTarget::Run(run) => Some(run),
            DeliveryTarget::Measured(_) => None,
        }
    }

    fn update(&self, change: impl FnOnce(&mut IngestionDeliveryProgress)) {
        if let DeliveryTarget::Measured(measurement) = &self.target {
            let mut m = recover_mutex_lock(measurement);
            if m.permit.is_some() {
                change(&mut m.progress);
            }
        }
    }

    pub(super) fn mark(&self, phase: IngestionMeasurementPhase) {
        self.update(|progress| {
            let timestamp = match phase {
                IngestionMeasurementPhase::Submitted => &mut progress.submitted_at,
                IngestionMeasurementPhase::ResidentAdmitted => &mut progress.resident_admitted_at,
                IngestionMeasurementPhase::Deferred => &mut progress.deferred_at,
                IngestionMeasurementPhase::ChannelAccepted => &mut progress.channel_accepted_at,
                IngestionMeasurementPhase::WorkerReceived => &mut progress.worker_received_at,
                IngestionMeasurementPhase::Dispatched => &mut progress.first_dispatched_at,
            };
            timestamp.get_or_insert_with(Instant::now);
        });
    }

    pub(super) fn start_attempt(&self) {
        self.update(|p| p.attempt_count = p.attempt_count.saturating_add(1));
    }

    pub(super) fn add_limiter_wait(&self, duration: Duration) {
        self.update(|p| p.limiter_wait = p.limiter_wait.saturating_add(duration));
    }

    pub(super) fn add_pool_wait(&self, duration: Duration) {
        self.update(|p| p.pool_wait = p.pool_wait.saturating_add(duration));
    }

    pub(super) fn add_transaction_time(&self, duration: Duration) {
        self.update(|p| p.transaction_time = p.transaction_time.saturating_add(duration));
    }

    pub(super) fn commit_started(&self) {
        recover_mutex_lock(&self.commit).in_progress = true;
    }

    pub(super) fn commit_acknowledged(&self) {
        recover_mutex_lock(&self.commit).in_progress = false;
    }

    pub(super) fn commit_failed(&self) {
        let mut commit = recover_mutex_lock(&self.commit);
        if std::mem::take(&mut commit.in_progress) && !commit.finished {
            commit.uncertain = true;
            self.update(|p| p.commit_was_uncertain = true);
        }
    }

    pub(super) fn finish(&self, terminal: IngestionDeliveryTerminal) {
        let mut commit = recover_mutex_lock(&self.commit);
        if std::mem::replace(&mut commit.finished, true) {
            return;
        }
        let uncertain = commit.uncertain || commit.in_progress;
        drop(commit);
        // A session fence can prevent a retry from checking a prior lost-ack
        // commit. Preserve uncertainty instead of asserting non-persistence.
        let terminal = if uncertain
            && matches!(
                terminal,
                IngestionDeliveryTerminal::Rejected(IngestionRejectionReason::SessionAdmission)
            ) {
            IngestionDeliveryTerminal::Unknown(
                IngestionUnknownReason::AdmissionAfterUncertainCommit,
            )
        } else {
            terminal
        };
        match &self.target {
            DeliveryTarget::Run(run) => run.account(terminal),
            DeliveryTarget::Measured(measurement) => {
                let mut m = recover_mutex_lock(measurement);
                if let Some(permit) = m.permit.take() {
                    m.progress.commit_was_uncertain = uncertain;
                    let report = IngestionDeliveryReport {
                        key: m.key,
                        terminal,
                        terminal_at: Instant::now(),
                        progress: m.progress.clone(),
                    };
                    drop(m);
                    permit.send(report);
                }
            }
        }
    }
}

impl Drop for DeliveryGuard {
    fn drop(&mut self) {
        self.finish(IngestionDeliveryTerminal::Unknown(
            IngestionUnknownReason::DeliveryDropped,
        ));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn committed() -> IngestionDeliveryTerminal {
        IngestionDeliveryTerminal::CommittedInserted
    }

    #[tokio::test]
    async fn session_admission_cannot_resolve_a_prior_uncertain_commit() {
        let (sink, mut receiver) = IngestionMeasurementSink::bounded(2);
        for (key, terminal, expected) in [
            (
                1,
                IngestionDeliveryTerminal::Rejected(IngestionRejectionReason::SessionAdmission),
                IngestionDeliveryTerminal::Unknown(
                    IngestionUnknownReason::AdmissionAfterUncertainCommit,
                ),
            ),
            (
                2,
                IngestionDeliveryTerminal::CommittedReplayed,
                IngestionDeliveryTerminal::CommittedReplayed,
            ),
        ] {
            let (token, _) = sink.try_start(IngestionDeliveryKey(key)).unwrap();
            let observation = token.into_observation();
            observation.commit_started();
            observation.commit_failed();
            observation.start_attempt();
            observation.finish(terminal);
            let report = receiver.recv().await.unwrap();
            assert!(report.progress.commit_was_uncertain);
            assert_eq!(report.terminal, expected);
        }
    }

    #[tokio::test]
    async fn reserved_capacity_covers_active_and_queued_reports() {
        let (sink, mut receiver) = IngestionMeasurementSink::bounded(2);
        let (first, _) = sink.try_start(IngestionDeliveryKey(1)).unwrap();
        let (second, _) = sink.try_start(IngestionDeliveryKey(2)).unwrap();
        assert_eq!(
            sink.try_start(IngestionDeliveryKey(3)).unwrap_err(),
            MeasurementUnavailable::Full
        );

        let first = first.into_observation();
        first.finish(committed());
        assert_eq!(
            sink.try_start(IngestionDeliveryKey(3)).unwrap_err(),
            MeasurementUnavailable::Full,
            "an unread report must retain its channel slot"
        );

        let report = receiver.recv().await.unwrap();
        assert_eq!(report.key, IngestionDeliveryKey(1));
        assert!(sink.try_start(IngestionDeliveryKey(3)).is_ok());

        drop(second);
    }

    #[tokio::test]
    async fn final_observation_clone_emits_delivery_dropped_once() {
        let (sink, mut receiver) = IngestionMeasurementSink::bounded(1);
        let (token, _) = sink.try_start(IngestionDeliveryKey(7)).unwrap();
        let observation = token.into_observation();
        let clone = observation.clone();

        drop(observation);
        assert_eq!(receiver.try_recv(), Err(mpsc::error::TryRecvError::Empty));
        drop(clone);

        let report = receiver.recv().await.unwrap();
        assert_eq!(report.key, IngestionDeliveryKey(7));
        assert_eq!(
            report.terminal,
            IngestionDeliveryTerminal::Unknown(IngestionUnknownReason::DeliveryDropped)
        );
        assert_eq!(receiver.try_recv(), Err(mpsc::error::TryRecvError::Empty));
    }

    #[tokio::test]
    async fn probe_does_not_retain_the_reserved_permit() {
        let (sink, mut receiver) = IngestionMeasurementSink::bounded(1);
        let (token, probe) = sink.try_start(IngestionDeliveryKey(10)).unwrap();

        drop(token);
        let report = receiver.recv().await.unwrap();
        assert_eq!(report.key, IngestionDeliveryKey(10));
        assert_eq!(probe.snapshot(), report.progress);

        assert!(sink.try_start(IngestionDeliveryKey(11)).is_ok());
        drop(probe);
    }

    #[tokio::test]
    async fn explicit_finish_beats_final_drop() {
        let (sink, mut receiver) = IngestionMeasurementSink::bounded(1);
        let (token, _) = sink.try_start(IngestionDeliveryKey(20)).unwrap();
        let observation = token.into_observation();
        let clone = observation.clone();

        observation.finish(IngestionDeliveryTerminal::CommittedReplayed);
        drop(observation);
        drop(clone);

        let report = receiver.recv().await.unwrap();
        assert_eq!(
            report.terminal,
            IngestionDeliveryTerminal::CommittedReplayed
        );
        assert_eq!(receiver.try_recv(), Err(mpsc::error::TryRecvError::Empty));
    }

    #[test]
    fn receiver_closure_is_harmless_to_active_delivery() {
        let (sink, receiver) = IngestionMeasurementSink::bounded(1);
        let (token, _) = sink.try_start(IngestionDeliveryKey(30)).unwrap();
        let observation = token.into_observation();

        drop(receiver);
        observation.mark(IngestionMeasurementPhase::Submitted);
        observation.finish(committed());
        drop(observation);

        assert_eq!(
            sink.try_start(IngestionDeliveryKey(31)).unwrap_err(),
            MeasurementUnavailable::Closed
        );
    }

    #[tokio::test]
    async fn commit_retry_retains_uncertainty() {
        let (sink, mut receiver) = IngestionMeasurementSink::bounded(1);
        let (token, probe) = sink.try_start(IngestionDeliveryKey(40)).unwrap();
        let observation = token.into_observation();

        observation.commit_failed();
        assert!(!probe.snapshot().commit_was_uncertain);

        observation.start_attempt();
        observation.commit_started();
        observation.commit_failed();
        observation.start_attempt();
        observation.commit_started();
        observation.commit_acknowledged();
        observation.finish(committed());

        let report = receiver.recv().await.unwrap();
        assert_eq!(report.progress.attempt_count, 2);
        assert!(report.progress.commit_was_uncertain);
    }

    #[tokio::test]
    async fn drop_during_commit_marks_the_report_uncertain() {
        let (sink, mut receiver) = IngestionMeasurementSink::bounded(1);
        let (token, _) = sink.try_start(IngestionDeliveryKey(50)).unwrap();
        let observation = token.into_observation();
        observation.commit_started();

        drop(observation);

        let report = receiver.recv().await.unwrap();
        assert_eq!(
            report.terminal,
            IngestionDeliveryTerminal::Unknown(IngestionUnknownReason::DeliveryDropped)
        );
        assert!(report.progress.commit_was_uncertain);
    }
}
