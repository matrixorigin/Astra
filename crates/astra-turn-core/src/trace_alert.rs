//! Trace alerting — automated rules evaluated on every turn's trace.
//!
//! Alerts are not exceptions — they don't stop the pipeline. They flow
//! to trace logs, session UI, and telemetry for observability.

use serde::{Deserialize, Serialize};

use crate::context_feedback::ContextFeedback;
use crate::pipeline_stats::PipelineStats;
use crate::recovery_state::RecoveryState;

/// Alert severity levels.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum AlertSeverity {
    Info,
    Warning,
    Error,
}

/// A single trace alert emitted by the pipeline.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TraceAlert {
    pub severity: AlertSeverity,
    pub rule: String,
    pub message: String,
    pub turn: u32,
}

/// Evaluate all alert rules against the current turn's state.
///
/// Called by the orchestrator after every Execute + Feedback cycle.
/// Returns alerts to be logged, surfaced in UI, or escalated.
pub fn evaluate_alerts(
    turn: u32,
    feedback: &ContextFeedback,
    stats: &PipelineStats,
    recovery: &RecoveryState,
) -> Vec<TraceAlert> {
    let mut alerts = Vec::new();

    // Rule 1: Explicit prompt cache break attribution
    if let Some(reason) = feedback.cache_break_detected.as_ref() {
        alerts.push(TraceAlert {
            severity: AlertSeverity::Warning,
            rule: "prompt_cache_break".into(),
            message: format!("Prompt cache break on turn {turn}: {reason}."),
            turn,
        });
    }

    // Rule 2: Cache cold start — no cache reads on turn > 1 without attribution
    if turn > 1
        && feedback.cache_break_detected.is_none()
        && feedback.cache_hit_ratio == 0.0
        && feedback.tokens.cache_creation > 0
    {
        alerts.push(TraceAlert {
            severity: AlertSeverity::Warning,
            rule: "cache_cold_start".into(),
            message: format!(
                "Cache hit ratio dropped to 0% on turn {turn}. cache_creation={} tokens.",
                feedback.tokens.cache_creation,
            ),
            turn,
        });
    }

    // Rule 3: Recent compaction frequency, without inferring its cause.
    if stats.has_new_compaction_cascade() {
        alerts.push(TraceAlert {
            severity: AlertSeverity::Warning,
            rule: "compaction_cascade".into(),
            message: "Multiple context compactions occurred recently. Their frequency alone does not establish why.".into(),
            turn,
        });
    }

    // Rule 4: Recovery loop — PTL errors >= 2
    if recovery.consecutive_ptl_errors >= 2 {
        alerts.push(TraceAlert {
            severity: AlertSeverity::Error,
            rule: "recovery_loop".into(),
            message: format!(
                "{} consecutive prompt-too-long errors. Consider aborting or forcing AggressivePrune.",
                recovery.consecutive_ptl_errors,
            ),
            turn,
        });
    }

    // Rule 5: Predictive miss — > 20% error between estimated and actual
    if stats.turns_executed >= 2 {
        let estimated_input = feedback.tokens.total_input();
        // If there's a big gap between what we expected and what we got,
        // the estimator needs widening. We use a simple heuristic here:
        // if cache_creation is > 20% of total input, something shifted.
        if estimated_input > 0 {
            let creation_ratio = feedback.tokens.cache_creation as f64 / estimated_input as f64;
            if creation_ratio > 0.20 && feedback.cache_break_detected.is_some() {
                alerts.push(TraceAlert {
                    severity: AlertSeverity::Warning,
                    rule: "predictive_miss".into(),
                    message: format!(
                        "Cache creation is {:.0}% of input tokens — predictive estimate may be off.",
                        creation_ratio * 100.0,
                    ),
                    turn,
                });
            }
        }
    }

    alerts
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context_feedback::CacheBreakReason;

    fn make_feedback(cache_read: u64, cache_creation: u64) -> ContextFeedback {
        ContextFeedback::from_usage(0, cache_read, cache_creation, 100, false)
    }

    #[test]
    fn severity_ordering() {
        assert!(AlertSeverity::Info < AlertSeverity::Warning);
        assert!(AlertSeverity::Warning < AlertSeverity::Error);
    }

    #[test]
    fn cache_cold_start_alert_on_turn_gt_1() {
        let f = make_feedback(0, 5000);
        let stats = PipelineStats::default();
        let recovery = RecoveryState::default();
        let alerts = evaluate_alerts(2, &f, &stats, &recovery);
        assert!(alerts.iter().any(|a| a.rule == "cache_cold_start"));
    }

    #[test]
    fn explicit_cache_break_emits_prompt_cache_break_alert() {
        let mut f = make_feedback(0, 5000);
        f.cache_break_detected = Some(CacheBreakReason::CacheControlChanged);
        let alerts = evaluate_alerts(3, &f, &PipelineStats::default(), &RecoveryState::default());
        assert!(alerts.iter().any(|a| a.rule == "prompt_cache_break"));
        assert!(!alerts.iter().any(|a| a.rule == "cache_cold_start"));
    }

    #[test]
    fn no_cache_cold_start_on_turn_1() {
        let f = make_feedback(0, 5000);
        let stats = PipelineStats::default();
        let recovery = RecoveryState::default();
        let alerts = evaluate_alerts(1, &f, &stats, &recovery);
        assert!(!alerts.iter().any(|a| a.rule == "cache_cold_start"));
    }

    #[test]
    fn healthy_feedback_produces_no_alerts() {
        let f = make_feedback(800, 200);
        let stats = PipelineStats {
            turns_executed: 5,
            avg_cache_hit_ratio: 0.75,
            ..Default::default()
        };
        let recovery = RecoveryState::default();

        let alerts = evaluate_alerts(5, &f, &stats, &recovery);

        assert!(
            alerts.is_empty(),
            "healthy feedback should not alert: {alerts:?}"
        );
    }

    #[test]
    fn compaction_cascade_alert_on_2_in_3_turns() {
        let f = make_feedback(1000, 0);
        let mut stats = PipelineStats {
            turns_executed: 5,
            ..Default::default()
        };
        stats.record_compaction(1000);
        stats.turns_executed = 6;
        stats.record_compaction(223_788);
        stats.turns_executed = 7;
        let recovery = RecoveryState::default();
        let alerts = evaluate_alerts(7, &f, &stats, &recovery);
        let alert = alerts
            .iter()
            .find(|a| a.rule == "compaction_cascade")
            .expect("recent compactions should remain observable");
        assert_eq!(
            alert.message,
            "Multiple context compactions occurred recently. Their frequency alone does not establish why."
        );
    }

    #[test]
    fn sustained_compaction_emits_one_alert_until_pressure_clears() {
        let feedback = make_feedback(1000, 0);
        let recovery = RecoveryState::default();
        let mut stats = PipelineStats::default();
        let mut alerts = 0;
        for turn in 1..=12 {
            stats.record_compaction(1000);
            stats.turns_executed = turn;
            alerts += evaluate_alerts(turn, &feedback, &stats, &recovery)
                .iter()
                .filter(|alert| alert.rule == "compaction_cascade")
                .count();
        }
        assert_eq!(alerts, 1);
        stats.turns_executed = 30;
        assert!(!stats.has_compaction_cascade());
        stats.record_compaction(1000);
        stats.turns_executed = 31;
        stats.record_compaction(1000);
        stats.turns_executed = 32;
        assert!(
            evaluate_alerts(32, &feedback, &stats, &recovery)
                .iter()
                .any(|alert| alert.rule == "compaction_cascade")
        );
    }

    #[test]
    fn feedback_compactions_emit_an_alert_on_the_real_feedback_path() {
        use crate::pipeline::{config::PipelineConfig, session::PipelineSession};

        let mut session = PipelineSession::new(PipelineConfig::default());
        session.recovery.record_ptl_error();
        let mut cascade_alerts = Vec::new();
        for turn in 1..=6 {
            let mut feedback = ContextFeedback::from_usage(100, 0, 500, 10, true);
            session.record_feedback("model", "test", &mut feedback, None);
            if evaluate_alerts(turn, &feedback, &session.stats, &session.recovery)
                .iter()
                .any(|alert| alert.rule == "compaction_cascade")
            {
                cascade_alerts.push(turn);
            }
        }
        assert_eq!(cascade_alerts, [3]);
    }

    #[test]
    fn spaced_feedback_compactions_use_the_same_turn_window_as_the_responder() {
        use crate::pipeline::{config::PipelineConfig, session::PipelineSession};

        for (compactions, expected_onset) in [
            (&[2, 4][..], Some(4)),
            (&[2, 5][..], None),
            (&[2, 6, 11][..], Some(11)),
            (&[2, 6, 12][..], None),
        ] {
            let mut session = PipelineSession::new(PipelineConfig::default());
            session.recovery.record_ptl_error();
            let mut alerts = Vec::new();
            for turn in 1..=*compactions.last().unwrap() {
                let cache_creation = if compactions.contains(&turn) { 500 } else { 0 };
                let mut feedback = ContextFeedback::from_usage(100, 0, cache_creation, 10, true);
                session.record_feedback("model", "test", &mut feedback, None);
                if evaluate_alerts(turn, &feedback, &session.stats, &session.recovery)
                    .iter()
                    .any(|alert| alert.rule == "compaction_cascade")
                {
                    alerts.push(turn);
                }
            }
            assert_eq!(alerts, expected_onset.into_iter().collect::<Vec<_>>());
            assert_eq!(
                session
                    .cascade_aware_limits(200_000)
                    .allow_tool_result_clearing,
                expected_onset.is_none(),
                "compactions at {compactions:?}"
            );
        }
    }

    #[test]
    fn compaction_since_last_feedback_is_visible_to_the_next_optimizer() {
        let mut stats = PipelineStats {
            turns_executed: 1,
            ..Default::default()
        };
        stats.record_compaction(1000);
        stats.turns_executed = 3;
        stats.record_compaction(1000);
        assert!(stats.has_compaction_cascade());
        stats.turns_executed = 4;
        assert!(stats.has_new_compaction_cascade());
        stats.turns_executed = 5;
        assert!(!stats.has_compaction_cascade());
        assert!(!stats.has_new_compaction_cascade());
    }

    #[test]
    fn recovery_loop_alert_on_ptl_gte_2() {
        let f = make_feedback(1000, 0);
        let stats = PipelineStats::default();
        let mut recovery = RecoveryState::default();
        recovery.record_ptl_error();
        recovery.record_ptl_error();
        let alerts = evaluate_alerts(5, &f, &stats, &recovery);
        assert!(alerts.iter().any(|a| a.rule == "recovery_loop"));
        assert!(alerts.iter().any(|a| a.severity == AlertSeverity::Error));
    }

    #[test]
    fn predictive_miss_alert_on_high_creation_ratio() {
        let mut f = make_feedback(0, 5000); // 100% creation
        f.cache_break_detected = Some(CacheBreakReason::UnknownColdStart);
        let stats = PipelineStats {
            turns_executed: 3,
            ..Default::default()
        };
        let recovery = RecoveryState::default();
        let alerts = evaluate_alerts(4, &f, &stats, &recovery);
        assert!(alerts.iter().any(|a| a.rule == "predictive_miss"));
    }
}
