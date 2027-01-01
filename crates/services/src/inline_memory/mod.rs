//! Inline memory: the operations Astra uses from Memoria, served in process
//! from Astra's own database through the shared connection pool.
//!
//! This module maps the Memoria v1 requests that Astra sends to typed storage
//! operations. Authentication, session ownership and receipt validation stay
//! with the callers, which treat both memory modes alike.

mod schema;
mod search;
mod sensitivity;
mod store;
mod versions;

use astra_core::SharedPool;
use astra_memoria::{InlineMemory, InlineMemoryReply, InlineMemoryRequest};
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};

pub(crate) use schema::INLINE_MEMORY_SCHEMA_TABLES;

const MAX_CONTENT_BYTES: usize = 32 * 1024;
const MAX_METADATA_BYTES: usize = 32 * 1024;
const MEMORY_TYPES: &[&str] = &[
    "semantic",
    "profile",
    "procedural",
    "working",
    "tool_result",
    "episodic",
];
const MAIN_BRANCH: &str = "main";

pub struct SqlMemory {
    pool: SharedPool,
}

/// A refused or failed operation, reported like the Memoria v1 API.
#[derive(Debug)]
struct Failure {
    status: StatusCode,
    message: String,
}

type Outcome<T> = Result<T, Failure>;

impl Failure {
    fn new(status: StatusCode, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
        }
    }

    fn invalid(message: impl Into<String>) -> Self {
        Self::new(StatusCode::UNPROCESSABLE_ENTITY, message)
    }

    fn not_found(what: impl std::fmt::Display) -> Self {
        Self::new(StatusCode::NOT_FOUND, format!("Not found: {what}"))
    }

    fn conflict(message: impl Into<String>) -> Self {
        Self::new(StatusCode::CONFLICT, message)
    }
}

impl From<sqlx::Error> for Failure {
    fn from(error: sqlx::Error) -> Self {
        tracing::error!(target: "astra::memory", %error, "inline memory storage failed");
        let status = match error {
            sqlx::Error::PoolTimedOut | sqlx::Error::PoolClosed | sqlx::Error::Io(_) => {
                StatusCode::SERVICE_UNAVAILABLE
            }
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        Self::new(status, "memory storage is unavailable")
    }
}

#[async_trait::async_trait]
impl InlineMemory for SqlMemory {
    async fn call(&self, owner: &str, request: InlineMemoryRequest) -> InlineMemoryReply {
        match self.dispatch(owner, &request).await {
            Ok((status, body)) => InlineMemoryReply {
                status,
                body: if status == StatusCode::NO_CONTENT {
                    String::new()
                } else {
                    body.to_string()
                },
            },
            Err(failure) => InlineMemoryReply {
                status: failure.status,
                body: failure.message,
            },
        }
    }

    async fn health(&self) -> Result<(), String> {
        self.probe().await.map_err(|error| error.to_string())
    }
}

impl SqlMemory {
    pub fn new(pool: SharedPool) -> Self {
        Self { pool }
    }

    async fn dispatch(
        &self,
        owner: &str,
        request: &InlineMemoryRequest,
    ) -> Outcome<(StatusCode, Value)> {
        if owner.is_empty() || owner.chars().count() > 128 {
            return Err(Failure::invalid("memory owner must be 1 to 128 characters"));
        }
        let path = request
            .path
            .strip_prefix("/v1/")
            .ok_or_else(|| Failure::not_found("memory endpoint"))?;
        let segments = path
            .split('/')
            .map(|part| {
                percent_encoding::percent_decode_str(part)
                    .decode_utf8()
                    .map_err(|_| Failure::invalid("memory path must be UTF-8"))
            })
            .collect::<Outcome<Vec<_>>>()?;
        let segments: Vec<&str> = segments.iter().map(AsRef::as_ref).collect();
        let params = Params(&request.params);
        let get = request.method == Method::GET;
        let post = request.method == Method::POST;
        let body = match segments.as_slice() {
            ["memories"] if get => self.list(owner, params).await?,
            ["memories"] if post => {
                return Ok((StatusCode::CREATED, self.store(owner, params).await?));
            }
            ["memories", kind @ ("retrieve" | "search")] if post => {
                let default = if *kind == "search" { 10 } else { 5 };
                self.recall(owner, params, default).await?
            }
            ["memories", "correct"] if post => self.correct(owner, None, params).await?,
            ["memories", "purge"] if post => self.purge(owner, params).await?,
            ["memories", id, "correct"] if request.method == Method::PUT => {
                self.correct(owner, Some(id), params).await?
            }
            ["memories", id, "feedback"] if post => {
                return Ok((StatusCode::CREATED, self.feedback(owner, id, params).await?));
            }
            ["memories", id] if get => self.get(owner, id).await?,
            ["memories", id] if request.method == Method::DELETE => {
                if self.forget(owner, &[*id]).await? == 0 {
                    return Err(Failure::not_found(id));
                }
                return Ok((StatusCode::NO_CONTENT, Value::Null));
            }
            ["profiles", "me"] if get => self.profile(owner).await?,
            ["reflect"] if post => self.reflect(owner, params).await?,
            ["snapshots"] if get => self.snapshots(owner, params).await?,
            ["snapshots"] if post => {
                return Ok((
                    StatusCode::CREATED,
                    self.create_snapshot(owner, params).await?,
                ));
            }
            ["snapshots", name, "rollback"] if post => self.rollback(owner, name).await?,
            ["snapshots", name, "diff"] if get => self.diff_snapshot(owner, name, params).await?,
            ["branches"] if get => self.branches(owner).await?,
            ["branches"] if post => {
                return Ok((
                    StatusCode::CREATED,
                    self.create_branch(owner, params).await?,
                ));
            }
            ["branches", name, "checkout"] if post => self.checkout(owner, name).await?,
            ["branches", name, "merge"] if post => self.merge(owner, name, params).await?,
            ["branches", name, "diff"] if get => self.diff_branch(owner, name, params).await?,
            ["health", "analyze"] if get => self.health_analyze(owner).await?,
            ["governance"] if post => self.governance(owner, params).await?,
            ["consolidate"] if post => self.consolidate(owner, params).await?,
            _ => return Err(Failure::not_found("memory endpoint")),
        };
        Ok((StatusCode::OK, body))
    }
}

/// Optional request fields. Null means absent; a wrong type is an error, so a
/// malformed filter can never widen a read.
#[derive(Clone, Copy)]
struct Params<'a>(&'a Value);

impl<'a> Params<'a> {
    fn text(self, key: &str) -> Outcome<Option<&'a str>> {
        match &self.0[key] {
            Value::Null => Ok(None),
            Value::String(value) if !value.contains('\0') => Ok(Some(value)),
            _ => Err(Failure::invalid(format!("{key} must be a string"))),
        }
    }

    /// Blank scope filters are refused instead of matching every record.
    fn scope(self, key: &str) -> Outcome<Option<&'a str>> {
        match self.text(key)? {
            Some(value) if value.trim().is_empty() || value.chars().count() > 128 => Err(
                Failure::invalid(format!("{key} must be 1 to 128 characters")),
            ),
            value => Ok(value),
        }
    }

    fn required(self, key: &str) -> Outcome<&'a str> {
        self.text(key)?
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| Failure::invalid(format!("{key} must not be empty")))
    }

    fn integer(self, key: &str, default: i64) -> Outcome<i64> {
        match &self.0[key] {
            Value::Null => Some(default),
            Value::String(value) => value.parse().ok(),
            value => value.as_i64(),
        }
        .ok_or_else(|| Failure::invalid(format!("{key} must be an integer")))
    }

    fn flag(self, key: &str) -> Outcome<bool> {
        match &self.0[key] {
            Value::Null => Ok(false),
            Value::Bool(value) => Ok(*value),
            _ => Err(Failure::invalid(format!("{key} must be a boolean"))),
        }
    }

    fn strings(self, key: &str) -> Outcome<Vec<&'a str>> {
        match &self.0[key] {
            Value::Null => Some(Vec::new()),
            Value::Array(values) => values.iter().map(Value::as_str).collect(),
            _ => None,
        }
        .ok_or_else(|| Failure::invalid(format!("{key} must be an array of strings")))
    }

    /// Inline memory always works on the checked-out branch.
    fn reject_branch(self) -> Outcome<()> {
        match self.text("branch")? {
            None => Ok(()),
            Some(_) => Err(Failure::invalid(
                "inline memory uses the checked-out branch; check out a branch first",
            )),
        }
    }
}

fn memory_type(value: &str) -> Outcome<&'static str> {
    MEMORY_TYPES
        .iter()
        .find(|known| **known == value)
        .copied()
        .ok_or_else(|| Failure::invalid(format!("Invalid memory type: {value}")))
}

/// Trust tiers carry their initial confidence and decay half-life in days.
#[derive(Clone, Copy, Debug, PartialEq)]
struct TrustTier {
    name: &'static str,
    confidence: f64,
    half_life_days: f64,
}

const TRUST_TIERS: [TrustTier; 4] = [
    TrustTier {
        name: "T1",
        confidence: 0.95,
        half_life_days: 365.0,
    },
    TrustTier {
        name: "T2",
        confidence: 0.85,
        half_life_days: 180.0,
    },
    TrustTier {
        name: "T3",
        confidence: 0.65,
        half_life_days: 60.0,
    },
    TrustTier {
        name: "T4",
        confidence: 0.40,
        half_life_days: 30.0,
    },
];

fn trust_tier(value: &str) -> Outcome<TrustTier> {
    TRUST_TIERS
        .into_iter()
        .find(|tier| tier.name == value)
        .ok_or_else(|| Failure::invalid(format!("Invalid trust tier: {value}")))
}

fn preview(content: &str) -> String {
    let mut text: String = content.chars().take(80).collect();
    if text.len() < content.len() {
        text.push_str("...");
    }
    text
}

fn new_id() -> String {
    uuid::Uuid::now_v7().simple().to_string()
}

fn text_result(text: String) -> Value {
    json!({"result": text})
}
