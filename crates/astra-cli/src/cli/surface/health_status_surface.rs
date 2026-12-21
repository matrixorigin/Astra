#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HealthStatusKind {
    Healthy,
    Unhealthy,
}

pub(crate) fn health_status_kind(status: &str) -> HealthStatusKind {
    match status {
        "ok" | "healthy" => HealthStatusKind::Healthy,
        _ => HealthStatusKind::Unhealthy,
    }
}

pub(crate) fn health_status_is_healthy(status: &str) -> bool {
    health_status_kind(status) == HealthStatusKind::Healthy
}

pub(crate) fn health_status_icon(status: &str) -> &'static str {
    if health_status_is_healthy(status) {
        "✓"
    } else {
        "⚠"
    }
}

pub(crate) fn api_probe_is_healthy(status: &str, database: &str) -> bool {
    health_status_is_healthy(status) && database == "connected"
}

pub(crate) fn api_health_body_is_healthy(body: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(body)
        .ok()
        .and_then(|value| {
            value
                .get("status")
                .and_then(serde_json::Value::as_str)
                .map(health_status_is_healthy)
        })
        .unwrap_or(false)
}

pub(crate) fn doctor_health_status(body: &str) -> Result<String, String> {
    let report: serde_json::Value = serde_json::from_str(body)
        .map_err(|_| "Server did not report a recognized health status.")?;
    let status = report["status"].as_str().unwrap_or_default();
    let healthy = health_status_is_healthy(status);
    let label = match status {
        _ if healthy => "Healthy",
        "degraded" => "Degraded",
        "unhealthy" => "Unhealthy",
        _ => return Err("Server did not report a recognized health status.".into()),
    };
    let database = report["database"]
        .as_str()
        .filter(|state| matches!(*state, "connected" | "unavailable" | "misconfigured"))
        .map(|state| format!("database: {state}"));
    let memoria = report["memoria"]
        .as_str()
        .filter(|state| matches!(*state, "connected" | "unavailable" | "disabled"))
        .map(|state| match report["memoria_probe_age_secs"].as_u64() {
            Some(0) => format!("Memoria: {state} just now"),
            Some(age) => {
                let elapsed = crate::cli::cli_config::cli_formatting::format_duration_suffix(
                    age.saturating_mul(1_000),
                );
                format!("Memoria: {state} when checked{elapsed} ago")
            }
            None => format!("Memoria: {state}"),
        });
    let api_major = report["interaction_api_major"]
        .as_str()
        .and_then(|major| major.parse::<u16>().ok())
        .map(|major| format!("interaction API: {major}"));
    let build = report["build_git_sha"]
        .as_str()
        .filter(|sha| matches!(sha.len(), 40 | 64) && sha.bytes().all(|b| b.is_ascii_hexdigit()))
        .map(|sha| match report["build_git_dirty"].as_bool() {
            Some(true) => format!("build: {sha} (dirty)"),
            _ => format!("build: {sha}"),
        });
    let facts = [database, memoria, api_major, build]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();
    let summary = if facts.is_empty() {
        label.into()
    } else {
        format!("{label} ({})", facts.join(", "))
    };
    // A healthy API can still report a disabled or unavailable memory service.
    // This is a service-level signal, not a probe of the caller's consent.
    if healthy && matches!(report["memoria"].as_str(), Some("disabled" | "unavailable")) {
        return Err(format!(
            "{summary}. Memory access is not confirmed; check with the server operator."
        ));
    }
    if healthy { Ok(summary) } else { Err(summary) }
}

#[cfg(test)]
mod tests {
    use super::{
        HealthStatusKind, api_health_body_is_healthy, api_probe_is_healthy, health_status_icon,
        health_status_kind,
    };

    #[test]
    fn health_status_helpers_classify_known_statuses() {
        assert_eq!(health_status_kind("ok"), HealthStatusKind::Healthy);
        assert_eq!(health_status_kind("healthy"), HealthStatusKind::Healthy);
        assert_eq!(health_status_kind("degraded"), HealthStatusKind::Unhealthy);
        assert_eq!(health_status_icon("ok"), "✓");
        assert_eq!(health_status_icon("error"), "⚠");
    }

    #[test]
    fn api_probe_requires_connected_database() {
        assert!(api_probe_is_healthy("healthy", "connected"));
        assert!(!api_probe_is_healthy("healthy", "disconnected"));
        assert!(!api_probe_is_healthy("degraded", "connected"));
    }

    #[test]
    fn api_health_body_requires_an_explicit_healthy_status() {
        assert!(api_health_body_is_healthy(r#"{"status":"healthy"}"#));
        assert!(api_health_body_is_healthy(r#"{"status":"ok"}"#));
        assert!(!api_health_body_is_healthy(r#"{"status":"degraded"}"#));
        assert!(!api_health_body_is_healthy(r#"{"status":"unhealthy"}"#));
        assert!(!api_health_body_is_healthy(r#"{"database":"connected"}"#));
        assert!(!api_health_body_is_healthy("not-json"));
    }

    #[test]
    fn doctor_warns_about_disabled_memory_even_when_server_is_healthy() {
        for state in ["disabled", "unavailable"] {
            let body = serde_json::json!({"status": "healthy", "memoria": state});
            let warning = super::doctor_health_status(&body.to_string()).unwrap_err();
            assert!(warning.contains(&format!("Memoria: {state}")));
            assert!(warning.contains("Memory access"));
        }
        for healthy in [
            r#"{"status":"ok"}"#,
            r#"{"status":"healthy","memoria":"connected"}"#,
        ] {
            assert!(super::doctor_health_status(healthy).is_ok());
        }
    }
}
