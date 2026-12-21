//! Retrieval outcomes and freshness labels shared by memory consumers.

/// Outcome of one bounded memory-retrieval stage. Empty successful results
/// are `Complete`, not `Unavailable`; consumers must never infer backend
/// health from the number of selected memories.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryRetrievalOutcome {
    #[default]
    NotAttempted,
    Pending,
    Invalidated,
    Complete,
    Partial,
    Unavailable,
}

impl MemoryRetrievalOutcome {
    #[must_use]
    pub fn combine(self, other: Self) -> Self {
        use MemoryRetrievalOutcome::{Complete, NotAttempted, Partial, Unavailable};
        match (self, other) {
            (NotAttempted, value) | (value, NotAttempted) => value,
            (Self::Pending, Self::Pending) => Self::Pending,
            (Self::Invalidated, Self::Invalidated) => Self::Invalidated,
            (Complete, Complete) => Complete,
            (Unavailable, Unavailable) => Unavailable,
            _ => Partial,
        }
    }

    #[must_use]
    pub fn was_attempted(self) -> bool {
        self != Self::NotAttempted
    }

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NotAttempted => "not_attempted",
            Self::Pending => "pending",
            Self::Invalidated => "invalidated",
            Self::Complete => "complete",
            Self::Partial => "partial",
            Self::Unavailable => "unavailable",
        }
    }
}

/// Use stable buckets rather than a daily count in cached prompt text.
pub fn freshness_label_for(days: i64, trust_tier: Option<&str>) -> Option<&'static str> {
    let (half_life, mid_label) = tier_params(trust_tier);
    match days {
        ..=1 => None,
        2..=7 => Some("this week"),
        days if days > half_life => Some("stale — verify first"),
        _ => Some(mid_label),
    }
}

fn tier_params(trust_tier: Option<&str>) -> (i64, &'static str) {
    match trust_tier {
        Some("T1") => (365, "within the year"),
        Some("T2") => (180, "within the half-year"),
        Some("T4") => (30, "within the month"),
        // T3 default when tier unknown.
        _ => (60, "within the two months"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn freshness_labels_are_stable_through_each_tier_boundary() {
        for (tier, half_life, label) in [
            (Some("T1"), 365, "within the year"),
            (Some("T2"), 180, "within the half-year"),
            (Some("T3"), 60, "within the two months"),
            (Some("T4"), 30, "within the month"),
            (None, 60, "within the two months"),
        ] {
            assert_eq!(freshness_label_for(0, tier), None);
            assert_eq!(freshness_label_for(1, tier), None);
            assert_eq!(freshness_label_for(2, tier), Some("this week"));
            assert_eq!(freshness_label_for(7, tier), Some("this week"));
            assert_eq!(freshness_label_for(8, tier), Some(label));
            assert_eq!(freshness_label_for(half_life, tier), Some(label));
            assert_eq!(
                freshness_label_for(half_life + 1, tier),
                Some("stale — verify first")
            );
        }
    }

    #[test]
    fn retrieval_outcome_combines_independent_queries_without_conflating_empty_and_failure() {
        use MemoryRetrievalOutcome::{
            Complete, Invalidated, NotAttempted, Partial, Pending, Unavailable,
        };

        assert_eq!(NotAttempted.combine(Complete), Complete);
        assert_eq!(Complete.combine(Complete), Complete);
        assert_eq!(Unavailable.combine(Unavailable), Unavailable);
        assert_eq!(Complete.combine(Unavailable), Partial);
        assert_eq!(Partial.combine(Complete), Partial);
        assert_eq!(Pending.combine(Pending), Pending);
        assert_eq!(Invalidated.combine(Invalidated), Invalidated);
        assert_eq!(Pending.combine(Invalidated), Partial);
    }
}
