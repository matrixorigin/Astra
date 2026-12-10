//! Bounded owner-and-model cooldown for background inference failures.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

pub const FAILURE_COOLDOWN: Duration = Duration::from_secs(5 * 60);
const MAX_SELECTOR_FAILURES: usize = 4096;

#[derive(Debug, Clone, Copy, Default)]
struct FailureRecord {
    at: Option<Instant>,
}

impl FailureRecord {
    fn is_unhealthy(&self, now: Instant, ttl: Duration) -> bool {
        self.at.is_some_and(|when| now.duration_since(when) < ttl)
    }
}

#[derive(Debug, Default)]
pub struct SelectorHealth {
    map: Mutex<HashMap<String, FailureRecord>>,
    ttl: Duration,
}

impl SelectorHealth {
    pub fn new() -> Self {
        Self::with_ttl(FAILURE_COOLDOWN)
    }

    pub fn with_ttl(ttl: Duration) -> Self {
        Self {
            map: Mutex::new(HashMap::new()),
            ttl,
        }
    }

    pub fn is_healthy(&self, model_name: &str) -> bool {
        self.map
            .lock()
            .map(|mut map| {
                let unhealthy = map
                    .get(model_name)
                    .copied()
                    .unwrap_or_default()
                    .is_unhealthy(Instant::now(), self.ttl);
                if !unhealthy {
                    map.remove(model_name);
                }
                !unhealthy
            })
            .unwrap_or(true)
    }

    pub fn mark_failed(&self, model_name: &str) {
        if let Ok(mut map) = self.map.lock() {
            if map.len() >= MAX_SELECTOR_FAILURES && !map.contains_key(model_name) {
                let now = Instant::now();
                map.retain(|_, failure| failure.is_unhealthy(now, self.ttl));
                if map.len() >= MAX_SELECTOR_FAILURES
                    && let Some(oldest) = map
                        .iter()
                        .min_by_key(|(_, failure)| failure.at)
                        .map(|(key, _)| key.clone())
                {
                    map.remove(&oldest);
                }
            }
            map.insert(
                model_name.to_string(),
                FailureRecord {
                    at: Some(Instant::now()),
                },
            );
        }
    }

    pub fn clear(&self, model_name: &str) {
        if let Ok(mut map) = self.map.lock() {
            map.remove(model_name);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn selector_failure_cools_down_independently() {
        let health = SelectorHealth::with_ttl(Duration::from_secs(60));
        health.mark_failed("bad");
        assert!(!health.is_healthy("bad"));
        assert!(health.is_healthy("good"));
        health.clear("bad");
        assert!(health.is_healthy("bad"));
    }
}
