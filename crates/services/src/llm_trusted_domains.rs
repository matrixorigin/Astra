use async_trait::async_trait;
use axum::{Json, http::StatusCode};
use chrono::{SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{MySql, Row, query, query_scalar};

use astra_core::{ErrorResponse, MatrixOneSettings, SharedPool, error_response, internal_error};

pub(crate) const TRUSTED_DOMAIN_PREFIX: &str = "llm-trusted-domain/";

fn domain_identity(host: &str, port: Option<u16>) -> String {
    let mut digest = Sha256::new();
    digest.update(host.as_bytes());
    digest.update([0]);
    digest.update(port.unwrap_or(0).to_be_bytes());
    format!("{:x}", digest.finalize())
}

fn config_key(domain_id: &str) -> String {
    format!("{TRUSTED_DOMAIN_PREFIX}{domain_id}")
}

/// Resolve exact normalized host/port pairs with one bounded PK query.
/// Portless entries authorize the default HTTPS port only.
pub(crate) async fn enabled_trusted_domains(
    pool: &sqlx::Pool<MySql>,
    endpoints: &[(String, u16)],
) -> Result<Vec<(String, u16)>, String> {
    let mut keys = std::collections::BTreeSet::new();
    for (host, port) in endpoints {
        keys.insert(config_key(&domain_identity(host, Some(*port))));
        if *port == 443 {
            keys.insert(config_key(&domain_identity(host, None)));
        }
    }
    if keys.is_empty() {
        return Ok(Vec::new());
    }
    let mut query = sqlx::QueryBuilder::<MySql>::new(
        "SELECT config_key, config_value FROM admin_config WHERE config_key IN (",
    );
    let mut params = query.separated(", ");
    for key in keys {
        params.push_bind(key);
    }
    params.push_unseparated(")");
    let rows = query
        .build()
        .fetch_all(pool)
        .await
        .map_err(|_| "Unable to check the model endpoint policy")?;
    let mut enabled = Vec::new();
    for row in rows {
        let value: String = row
            .try_get("config_value")
            .map_err(|_| "Unable to check the model endpoint policy")?;
        let key: String = row
            .try_get("config_key")
            .map_err(|_| "Unable to check the model endpoint policy")?;
        let domain: LlmTrustedDomainRecord = serde_json::from_str(&value)
            .map_err(|_| "Unable to check the model endpoint policy")?;
        let expected_id = domain_identity(&domain.domain_host, domain.domain_port);
        if domain.domain_id != expected_id || key != config_key(&expected_id) {
            return Err("Unable to check the model endpoint policy".into());
        }
        if domain.is_enabled {
            enabled.push((domain.domain_host, domain.domain_port.unwrap_or(443)));
        }
    }
    Ok(enabled)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LlmTrustedDomainRecord {
    pub domain_id: String,
    pub domain_host: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub domain_port: Option<u16>,
    pub is_enabled: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LlmTrustedDomainUpsertRequestData {
    pub domain_host: String,
    pub domain_port: Option<u16>,
    pub is_enabled: bool,
    pub description: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LlmTrustedDomainDeleteResponse {
    pub status: String,
}

#[derive(Debug, Deserialize)]
pub struct LlmTrustedDomainUpsertRequest {
    pub domain_host: String,
    #[serde(default)]
    pub domain_port: Option<u16>,
    #[serde(default = "default_enabled")]
    pub is_enabled: bool,
    #[serde(default)]
    pub description: Option<String>,
}

fn default_enabled() -> bool {
    true
}

#[async_trait]
pub trait LlmTrustedDomainService: Send + Sync {
    async fn list_trusted_domains(
        &self,
    ) -> Result<Vec<LlmTrustedDomainRecord>, (StatusCode, Json<ErrorResponse>)>;

    async fn upsert_trusted_domain(
        &self,
        updated_by: Option<&str>,
        request: LlmTrustedDomainUpsertRequestData,
    ) -> Result<LlmTrustedDomainRecord, (StatusCode, Json<ErrorResponse>)>;

    async fn delete_trusted_domain(
        &self,
        domain_id: &str,
    ) -> Result<LlmTrustedDomainDeleteResponse, (StatusCode, Json<ErrorResponse>)>;
}

#[derive(Clone, Debug)]
pub struct DatabaseLlmTrustedDomainService {
    matrixone: MatrixOneSettings,
    pool: Option<SharedPool>,
}

impl DatabaseLlmTrustedDomainService {
    pub fn new(matrixone: MatrixOneSettings) -> Self {
        Self {
            matrixone,
            pool: None,
        }
    }

    pub fn with_pool(mut self, pool: SharedPool) -> Self {
        self.pool = Some(pool);
        self
    }

    async fn get_pool(&self) -> Result<sqlx::Pool<sqlx::MySql>, sqlx::Error> {
        crate::require_shared_pool(
            self.pool.as_ref(),
            "DatabaseLlmTrustedDomainService",
            &self.matrixone,
        )
    }

    fn normalize_domain_host(raw: &str) -> Result<String, (StatusCode, Json<ErrorResponse>)> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(error_response(
                StatusCode::BAD_REQUEST,
                "domain_host must not be empty",
            ));
        }
        if trimmed.contains("://") {
            return Err(error_response(
                StatusCode::BAD_REQUEST,
                "domain_host must be host only (without URL scheme)",
            ));
        }
        let parsed = reqwest::Url::parse(&format!("http://{trimmed}")).map_err(|error| {
            error_response(
                StatusCode::BAD_REQUEST,
                format!("domain_host is invalid: {error}"),
            )
        })?;
        if parsed.username() != ""
            || parsed.password().is_some()
            || parsed.path() != "/"
            || parsed.query().is_some()
            || parsed.fragment().is_some()
            || parsed.port().is_some()
        {
            return Err(error_response(
                StatusCode::BAD_REQUEST,
                "domain_host must be host only (without path/query/port)",
            ));
        }
        let Some(host) = parsed.host_str() else {
            return Err(error_response(
                StatusCode::BAD_REQUEST,
                "domain_host must include a host",
            ));
        };
        Ok(host.to_ascii_lowercase())
    }
}

#[async_trait]
impl LlmTrustedDomainService for DatabaseLlmTrustedDomainService {
    async fn list_trusted_domains(
        &self,
    ) -> Result<Vec<LlmTrustedDomainRecord>, (StatusCode, Json<ErrorResponse>)> {
        let pool = self.get_pool().await.map_err(internal_error)?;
        let values: Vec<String> =
            query_scalar("SELECT config_value FROM admin_config WHERE config_key LIKE ?")
                .bind(format!("{TRUSTED_DOMAIN_PREFIX}%"))
                .fetch_all(&pool)
                .await
                .map_err(internal_error)?;
        let mut domains = values
            .iter()
            .map(|value| {
                serde_json::from_str::<LlmTrustedDomainRecord>(value).map_err(internal_error)
            })
            .collect::<Result<Vec<_>, _>>()?;
        domains.sort_by(|left, right| {
            (&left.domain_host, left.domain_port).cmp(&(&right.domain_host, right.domain_port))
        });
        Ok(domains)
    }

    async fn upsert_trusted_domain(
        &self,
        updated_by: Option<&str>,
        request: LlmTrustedDomainUpsertRequestData,
    ) -> Result<LlmTrustedDomainRecord, (StatusCode, Json<ErrorResponse>)> {
        let pool = self.get_pool().await.map_err(internal_error)?;
        let domain_host = Self::normalize_domain_host(&request.domain_host)?;
        if request.domain_port == Some(0) {
            return Err(error_response(
                StatusCode::BAD_REQUEST,
                "domain_port must be between 1 and 65535 when provided",
            ));
        }
        let domain_id = domain_identity(&domain_host, request.domain_port);
        let key = config_key(&domain_id);
        let mut transaction = pool.begin().await.map_err(internal_error)?;
        let existing: Option<String> =
            query_scalar("SELECT config_value FROM admin_config WHERE config_key = ? FOR UPDATE")
                .bind(&key)
                .fetch_optional(&mut *transaction)
                .await
                .map_err(internal_error)?;
        let now = Utc::now().to_rfc3339_opts(SecondsFormat::Micros, true);
        let created_at = existing
            .as_ref()
            .map(|value| serde_json::from_str::<LlmTrustedDomainRecord>(value))
            .transpose()
            .map_err(internal_error)?
            .map_or_else(|| now.clone(), |domain| domain.created_at);
        let domain = LlmTrustedDomainRecord {
            domain_id,
            domain_host,
            domain_port: request.domain_port,
            is_enabled: request.is_enabled,
            description: request
                .description
                .map(|value| value.trim().to_owned())
                .filter(|value| !value.is_empty()),
            created_at,
            updated_at: now,
        };
        query(
            "INSERT INTO admin_config (config_key, config_value, updated_by, updated_at)
             VALUES (?, ?, ?, NOW(6))
             ON DUPLICATE KEY UPDATE config_value = VALUES(config_value),
                 updated_by = VALUES(updated_by), updated_at = VALUES(updated_at)",
        )
        .bind(&key)
        .bind(serde_json::to_string(&domain).map_err(internal_error)?)
        .bind(updated_by.map(str::trim).filter(|value| !value.is_empty()))
        .execute(&mut *transaction)
        .await
        .map_err(internal_error)?;
        transaction.commit().await.map_err(internal_error)?;
        Ok(domain)
    }

    async fn delete_trusted_domain(
        &self,
        domain_id: &str,
    ) -> Result<LlmTrustedDomainDeleteResponse, (StatusCode, Json<ErrorResponse>)> {
        let pool = self.get_pool().await.map_err(internal_error)?;
        let domain_id = domain_id.trim();
        if domain_id.len() != 64
            || !domain_id
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
        {
            return Err(error_response(
                StatusCode::BAD_REQUEST,
                "invalid trusted domain identity",
            ));
        }
        let result = query("DELETE FROM admin_config WHERE config_key = ?")
            .bind(config_key(domain_id))
            .execute(&pool)
            .await
            .map_err(internal_error)?;
        if result.rows_affected() == 0 {
            return Err(error_response(
                StatusCode::NOT_FOUND,
                format!("trusted domain '{domain_id}' not found"),
            ));
        }
        Ok(LlmTrustedDomainDeleteResponse {
            status: "deleted".to_string(),
        })
    }
}

pub struct UnconfiguredLlmTrustedDomainService;

#[async_trait]
impl LlmTrustedDomainService for UnconfiguredLlmTrustedDomainService {
    async fn list_trusted_domains(
        &self,
    ) -> Result<Vec<LlmTrustedDomainRecord>, (StatusCode, Json<ErrorResponse>)> {
        Err(internal_error("llm trusted domain service not configured"))
    }

    async fn upsert_trusted_domain(
        &self,
        _: Option<&str>,
        _: LlmTrustedDomainUpsertRequestData,
    ) -> Result<LlmTrustedDomainRecord, (StatusCode, Json<ErrorResponse>)> {
        Err(internal_error("llm trusted domain service not configured"))
    }

    async fn delete_trusted_domain(
        &self,
        _: &str,
    ) -> Result<LlmTrustedDomainDeleteResponse, (StatusCode, Json<ErrorResponse>)> {
        Err(internal_error("llm trusted domain service not configured"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn upsert_request_defaults_enabled() {
        let req: LlmTrustedDomainUpsertRequest =
            serde_json::from_str(r#"{"domain_host":"catalog"}"#).expect("request should parse");
        assert!(req.is_enabled);
        assert_eq!(req.domain_port, None);
    }
}
