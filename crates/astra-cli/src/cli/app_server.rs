//! Stdio app-server for long-lived gateway integrations.
//!
//! The protocol intentionally mirrors the subset of Codex app-server used by
//! long-lived gateway integrations: JSON-RPC lines on stdin/stdout, with turn
//! progress emitted as notifications.

mod guidance;
mod observation;
mod structured;
pub(crate) mod wire;

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;

use astra_turn_core::chat_turn_sse_dispatch::{
    DurableRunTerminal, DurableRunTerminalStatus, RecordedRunOutput,
};
use serde_json::Value;
use std::io::BufRead;
use std::time::Duration;
use tokio::sync::{Mutex, oneshot};
use tokio_util::sync::CancellationToken;

use crate::cli::chat_stream::{ApprovalOutcome, ApprovalRequest, ApprovalResponse, StreamEvent};
use crate::cli::cli_config::cli_utils::{CliOwnerAuthSnapshot, get_profile_and_token};
use crate::cli::permission_manager::{PermissionLoadPolicy, PermissionManager, PermissionMode};
use crate::cli::session::session_continuation::try_load_session_continuation_for_recovery;
use crate::cli::session::session_runtime;
use crate::cli::stream::streaming_types::StreamResult;
use crate::{ExplainMode, cli::chat_stream::BasicCliChatContext};

#[derive(Clone, Debug)]
struct JsonWriter(
    tokio::sync::mpsc::Sender<(String, oneshot::Sender<Result<(), String>>)>,
    Option<Arc<wire::Connection>>,
);

impl Default for JsonWriter {
    fn default() -> Self {
        Self::start(
            |line| match crate::cli::stream::output_sink::write_stdout_line(line) {
                Ok(crate::cli::stream::output_sink::OutputWriteStatus::Written) => Ok(()),
                Ok(crate::cli::stream::output_sink::OutputWriteStatus::Closed) => {
                    Err("stdout output transport closed by its consumer".into())
                }
                Err(error) => Err(format!("stdout write failed: {error}")),
            },
        )
    }
}

impl JsonWriter {
    fn start(mut write: impl FnMut(&str) -> Result<(), String> + Send + 'static) -> Self {
        let (tx, mut rx) =
            tokio::sync::mpsc::channel::<(String, oneshot::Sender<Result<(), String>>)>(1);
        std::thread::Builder::new()
            .name("astra-app-server-output".into())
            .spawn(move || {
                while let Some((line, reply)) = rx.blocking_recv() {
                    // A timed-out queued request must not appear after its
                    // caller has already handled delivery failure.
                    if !reply.is_closed() {
                        let _ = reply.send(write(&line));
                    }
                }
            })
            .expect("start app-server output thread");
        Self(tx, None)
    }
}

#[derive(Clone)]
struct ServerContext {
    api: astra_thin_client::ThinClient,
    auth_profile: Option<String>,
    owner: Option<CliOwnerAuthSnapshot>,
    default_model: Option<String>,
    system_prompt: Option<String>,
    // Loaded before entering the caller-selected workspace.
    runtime_config: Arc<astra_config::RuntimeConfig>,
}

impl ServerContext {
    async fn auth_snapshot(&self) -> Result<(String, CliOwnerAuthSnapshot), AppServerFailure> {
        // Reuse the login captured at initialize. A new login may have the
        // same account scope but must never inherit a waiting attachment.
        let owner = match &self.owner {
            Some(owner) => owner.clone(),
            None => crate::cli::cli_config::cli_utils::try_presented_owner_auth_snapshot()
                .map_err(AppServerFailure::credential_miss)?,
        };
        if !owner.is_current()
            || self
                .auth_profile
                .as_ref()
                .is_some_and(|name| Some(name) != owner.profile_name.as_ref())
        {
            return Err(AppServerFailure::action_credentials_unavailable());
        }
        let token = if let Some(binding) = &owner.native_binding {
            if binding.endpoint().trim_end_matches('/')
                != self.api.api_origin().trim_end_matches('/')
            {
                return Err(AppServerFailure::action_credentials_unavailable());
            }
            let token = binding
                .try_access_token_with_rejected(None)
                .await
                .map_err(|e| AppServerFailure::credential_miss(e.access_miss()))?;
            binding
                .validate_grant(&token)
                .await
                .map_err(AppServerFailure::credential_miss)?;
            token
        } else {
            let binding = owner
                .legacy_binding
                .as_ref()
                .ok_or_else(AppServerFailure::action_credentials_unavailable)?;
            let token = session_runtime::resolve_legacy_read(&owner, binding.try_bearer())
                .await
                .map_err(AppServerFailure::credential_miss)?;
            if session_runtime::uses_environment_access_token(&token) {
                return Err(AppServerFailure::action_credentials_unavailable());
            }
            token
        };
        if !owner.is_current() {
            return Err(AppServerFailure::action_credentials_unavailable());
        }
        Ok((token, owner))
    }

    async fn scoped_auth(
        &self,
        scope: &str,
    ) -> Result<(String, CliOwnerAuthSnapshot), AppServerFailure> {
        let (token, owner) = self.auth_snapshot().await?;
        if self.chat_action_scope(&owner).as_deref() != Some(scope) {
            return Err(AppServerFailure::action_credentials_unavailable());
        }
        Ok((token, owner))
    }

    // NativeStore owns durable rotation settlement independently of this
    // waiter. Only credential acquisition can be retried, never admission.
    async fn attachment_auth(
        &self,
        scope: &str,
        admission: Option<tokio::time::Instant>,
    ) -> Result<(String, CliOwnerAuthSnapshot), AppServerFailure> {
        use tokio::time::Instant;
        let limit = Instant::now() + Duration::from_secs(20);
        let deadline = admission.map_or(limit, |end| end.min(limit));
        let acquire = async {
            let mut delay = Duration::from_millis(25);
            loop {
                match self.scoped_auth(scope).await {
                    Err(busy) if busy.code == "credentials_busy" => {
                        tokio::time::sleep(delay).await;
                        delay = (delay * 2).min(Duration::from_millis(500));
                    }
                    result => return result,
                }
            }
        };
        tokio::select! {
            biased;
            _ = tokio::time::sleep_until(deadline) => Err(AppServerFailure::credentials_busy()),
            result = acquire => result,
        }
    }

    fn chat_action_scope(&self, owner: &CliOwnerAuthSnapshot) -> Option<String> {
        use sha2::{Digest, Sha256};

        let account = owner.server_account_id.as_deref()?;
        let route = self.api.base_url().join("./").ok()?;
        let scope = Sha256::new()
            .chain_update(b"astra.stdio-chat-action-scope.v1\0")
            .chain_update(route.as_str())
            .chain_update([0])
            .chain_update(account)
            .finalize();
        Some(format!("{scope:x}"))
    }
}

#[derive(Default)]
struct AppState {
    thread_id: Option<String>,
    developer_instructions: Option<String>,
    active_turn: Option<ActiveTurn>,
    // Wake the guidance worker when its current turn loses the active slot.
    turn_changed: CancellationToken,
    pending_approvals: HashMap<String, PendingApproval>,
    approvals_closed: Arc<std::sync::Mutex<bool>>,
    guidance_bindings: HashMap<(String, String, String), Arc<guidance::RunGuidanceBinding>>,
}

impl AppState {
    fn notify_turn_changed(&mut self) {
        self.turn_changed.cancel();
        self.turn_changed = CancellationToken::new();
    }
}

struct ActiveTurn {
    thread_id: String,
    turn_id: String,
    cancel: Arc<CancellationToken>,
    guidance: Option<guidance::RunGuidance>,
}

struct PendingApproval {
    // Dropping the prompt also wakes its sole outstanding grant check.
    grant_waiter: Option<oneshot::Sender<()>>,
    thread_id: String,
    turn_id: String,
    response_tx: oneshot::Sender<PendingApprovalResponse>,
    delivered: oneshot::Receiver<bool>,
    outcome: Option<oneshot::Receiver<ApprovalOutcome>>,
}

#[derive(Debug)]
enum PendingApprovalResponse {
    User(
        ApprovalResponse,
        Option<astra_credentials::CredentialReadLease>,
    ),
    Deny,
}

struct ApprovalDelivery {
    closed: Arc<std::sync::Mutex<bool>>,
    target: oneshot::Sender<ApprovalResponse>,
    response: oneshot::Receiver<PendingApprovalResponse>,
    delivered: oneshot::Sender<bool>,
}

const TURN_CONFLICT_CODE: &str = "turn_conflict";
const SESSION_PERSISTENCE_FAILED_CODE: &str = "session_persistence_failed";
const SESSION_PROJECTION_FAILED_CODE: &str = "session_projection_failed";
const SESSION_COMMIT_UNKNOWN_CODE: &str = "session_commit_unknown";
const TURN_FAILED_CODE: &str = "turn_failed";
const ACTION_CREDENTIALS_UNAVAILABLE: &str = "credentials_unavailable";
const EDGE_REGISTRATION_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_RPC_ID_BYTES: usize = 512;
// Leave headroom for gateway clients with a 30-second app-server RPC deadline.
const SESSION_BIND_TIMEOUT: Duration = Duration::from_secs(25);
const APPROVAL_CONFIRM_TIMEOUT: Duration = Duration::from_secs(25);
const EVENT_DRAIN_TIMEOUT: Duration = Duration::from_secs(6);

#[derive(Clone, Debug, PartialEq, Eq)]
struct AppServerFailure {
    code: &'static str,
    message: String,
    retryable: bool,
    committed: bool,
    commit_unknown: bool,
    projection_repair_required: bool,
    canonical_session_id: Option<String>,
    guidance_run_id: Option<Box<str>>,
    guidance_intent_id: Option<Box<str>>,
    guidance_blocking_intent_id: Option<Box<str>>,
    guidance_attempt_not_admitted: bool,
}

impl AppServerFailure {
    fn approval_closed(message: &str) -> Self {
        Self {
            code: "approval_closed",
            ..Self::turn_failed(message)
        }
    }

    fn approval_unconfirmed() -> Self {
        Self {
            code: "approval_unconfirmed",
            commit_unknown: true,
            ..Self::turn_failed(
                "The Server did not confirm the approval decision. Check the run before acting again.",
            )
        }
    }

    fn credential_miss(miss: astra_credentials::native::AccessMiss) -> Self {
        use astra_credentials::native::AccessMiss;
        if matches!(
            miss,
            AccessMiss::CredentialBusy | AccessMiss::RefreshInProgress
        ) {
            Self::credentials_busy()
        } else {
            Self::action_credentials_unavailable()
        }
    }

    fn credentials_busy() -> Self {
        Self {
            code: "credentials_busy",
            retryable: true,
            ..Self::turn_failed("Credentials are busy. Retry shortly.")
        }
    }

    fn action_credentials_unavailable() -> Self {
        Self {
            code: ACTION_CREDENTIALS_UNAVAILABLE,
            ..Self::turn_failed("Use the original Astra server and account to continue this task")
        }
    }

    fn turn_conflict(method: &str, active_turn_id: &str) -> Self {
        Self {
            code: TURN_CONFLICT_CODE,
            message: format!(
                "{method} conflicts with active turn `{active_turn_id}`; interrupt it or wait for settlement"
            ),
            retryable: true,
            committed: false,
            commit_unknown: false,
            projection_repair_required: false,
            canonical_session_id: None,
            guidance_run_id: None,
            guidance_intent_id: None,
            guidance_blocking_intent_id: None,
            guidance_attempt_not_admitted: false,
        }
    }

    fn session_execution_conflict(session_id: &str) -> Self {
        Self {
            code: TURN_CONFLICT_CODE,
            message: format!(
                "thread `{session_id}` already has an active execution; wait for settlement"
            ),
            retryable: true,
            committed: false,
            commit_unknown: false,
            projection_repair_required: false,
            canonical_session_id: None,
            guidance_run_id: None,
            guidance_intent_id: None,
            guidance_blocking_intent_id: None,
            guidance_attempt_not_admitted: false,
        }
    }

    fn session_persistence_failed(
        settlement: crate::cli::command_router::HeadlessSessionSettlement,
    ) -> Self {
        use crate::cli::command_router::HeadlessCanonicalCommitStatus;

        let committed = settlement.commit_status == HeadlessCanonicalCommitStatus::Committed;
        let commit_unknown = settlement.commit_status == HeadlessCanonicalCommitStatus::Unknown;
        Self {
            code: match settlement.commit_status {
                HeadlessCanonicalCommitStatus::Committed => SESSION_PROJECTION_FAILED_CODE,
                HeadlessCanonicalCommitStatus::Unknown => SESSION_COMMIT_UNKNOWN_CODE,
                HeadlessCanonicalCommitStatus::ContentOmitted
                | HeadlessCanonicalCommitStatus::NotRequested
                | HeadlessCanonicalCommitStatus::NotCommitted => SESSION_PERSISTENCE_FAILED_CODE,
            },
            message: settlement
                .persistence_error
                .unwrap_or_else(|| "session persistence did not settle".to_string()),
            // Model/tool side effects already ran before local settlement. A
            // business-turn retry is unsafe without end-to-end idempotency,
            // even when readback proves that the canonical commit is absent.
            retryable: false,
            committed,
            commit_unknown,
            projection_repair_required: settlement.projection_repair_required,
            canonical_session_id: settlement.canonical_session_id,
            guidance_run_id: None,
            guidance_intent_id: None,
            guidance_blocking_intent_id: None,
            guidance_attempt_not_admitted: false,
        }
    }

    fn local_workspace(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            retryable: false,
            committed: false,
            commit_unknown: false,
            projection_repair_required: false,
            canonical_session_id: None,
            guidance_run_id: None,
            guidance_intent_id: None,
            guidance_blocking_intent_id: None,
            guidance_attempt_not_admitted: false,
        }
    }

    fn turn_failed(message: impl Into<String>) -> Self {
        Self {
            code: TURN_FAILED_CODE,
            message: message.into(),
            retryable: false,
            committed: false,
            commit_unknown: false,
            projection_repair_required: false,
            canonical_session_id: None,
            guidance_run_id: None,
            guidance_intent_id: None,
            guidance_blocking_intent_id: None,
            guidance_attempt_not_admitted: false,
        }
    }

    fn with_guidance_receipt(mut self, run_id: &str, intent_id: &str) -> Self {
        self.guidance_run_id = Some(run_id.into());
        self.guidance_intent_id = Some(intent_id.into());
        self
    }
}

impl From<String> for AppServerFailure {
    fn from(message: String) -> Self {
        Self::turn_failed(message)
    }
}

struct TurnRequest {
    accepted: Option<wire::Accepted>,
    state: Arc<Mutex<AppState>>,
    thread_id: String,
    turn_id: String,
    message: String,
    params: Value,
    developer_instructions: Option<String>,
    permission_mode: PermissionMode,
    action_id: Option<uuid::Uuid>,
    cancel: Arc<CancellationToken>,
}

#[derive(Debug)]
enum TurnOutcome {
    Terminal {
        thread_id: String,
        status: DurableRunTerminalStatus,
        event_index: Option<u32>,
        error: Option<String>,
        refresh_thread: bool,
    },
    Deferred(&'static str),
}

impl TurnOutcome {
    fn from_run(thread_id: String, terminal: &DurableRunTerminal, refresh_thread: bool) -> Self {
        Self::Terminal {
            thread_id,
            status: terminal.status,
            event_index: None,
            error: terminal.error.clone(),
            refresh_thread,
        }
    }

    fn stopped_before_admission(thread_id: &str, refresh_thread: bool) -> Self {
        Self::Terminal {
            thread_id: thread_id.to_owned(),
            status: DurableRunTerminalStatus::Cancelled,
            event_index: None,
            error: None,
            refresh_thread,
        }
    }
}

pub(crate) async fn run_stdio_app_server(name: &str, bound: Option<String>) -> Result<(), String> {
    if astra_core::local_state::local_state_root_override().is_some_and(|root| !root.is_absolute())
    {
        return Err("ASTRA_LOCAL_STATE_ROOT must be an absolute path".into());
    }
    for name in ["ASTRA_CLI_CREDENTIALS_DIR", "HOME", "TMPDIR"] {
        if std::env::var_os(name).is_some_and(|root| !std::path::Path::new(&root).is_absolute()) {
            return Err(format!("{name} must be an absolute path"));
        }
    }
    if !astra_core::local_state::local_state_root().is_absolute() {
        return Err("resolved local state root must be an absolute path".into());
    }
    if !std::env::temp_dir().is_absolute() {
        return Err("resolved temporary directory must be an absolute path".into());
    }
    if astra_services::session_journal::journal_content_redact_enabled() {
        return Err("stdio requires durable local continuation".into());
    }
    let caller = wire::Caller::load(name, bound)?;

    let login = caller.bind_login();
    // Resolve user settings, environment and the CLI overlay in a private cwd;
    // neither the launch directory nor the granted workspace is a config source.
    let private = tempfile::tempdir().map_err(|_| "Cannot create isolated working directory")?;
    std::env::set_current_dir(private.path()).map_err(|_| "Cannot isolate working directory")?;
    let runtime_config = Arc::new(astra_config::RuntimeConfig::load());
    // Some tools use the process-wide cached config (not the per-turn copy).
    // Initialize it while the project layer is still inaccessible as well.
    let _ = astra_config::RuntimeConfig::cached();
    let scratch = if let Some(root) = &caller.workspace {
        std::env::set_current_dir(root).map_err(|_| "Cannot enter selected workspace")?;
        None
    } else {
        Some(private)
    };
    let ctx = ServerContext {
        api: astra_thin_client::ThinClient::new(&caller.api_url, None)
            .map_err(|_| "Invalid caller API")?,
        auth_profile: Some(caller.login.clone()),
        owner: None,
        default_model: None,
        system_prompt: None,
        runtime_config,
    };
    let connection = wire::Connection::new(caller, login);
    let writer = JsonWriter(JsonWriter::default().0, Some(Arc::new(connection)));
    // A blocked stdin read must not keep a broken attachment alive. Use a
    // detached reader, like stdout, with bounded read-ahead.
    let (tx, rx) = tokio::sync::mpsc::channel(1);
    std::thread::Builder::new()
        .name("astra-app-server-input".into())
        .spawn(move || {
            for line in wire::lines(std::io::stdin().lock()) {
                if tx.blocking_send(line).is_err() {
                    break;
                }
            }
        })
        .map_err(|error| format!("start app-server input: {error}"))?;
    let result = run_app_server_lines(
        tokio_stream::wrappers::ReceiverStream::new(rx),
        ctx,
        Arc::new(Mutex::new(AppState::default())),
        writer,
        SESSION_BIND_TIMEOUT,
    )
    .await;
    drop(scratch);
    result
}

async fn run_app_server_lines(
    mut lines: impl tokio_stream::Stream<Item = std::io::Result<String>> + Unpin,
    ctx: ServerContext,
    state: Arc<Mutex<AppState>>,
    writer: JsonWriter,
    session_bind_timeout: Duration,
) -> Result<(), String> {
    let terminal_lost = writer
        .1
        .as_ref()
        .map(|wire| wire.terminal_lost.clone())
        .unwrap_or_default();
    let closed = state.lock().await.approvals_closed.clone();
    let result = tokio::select! {
        biased;
        _ = terminal_lost.cancelled() => Err("stdio terminal delivery failed".into()),
        result = dispatch_lines(&mut lines, ctx, state.clone(), writer, session_bind_timeout) => result,
    };
    // Fence even responses queued for a tool before awaiting the state lock
    // or draining guidance. The relay never holds both locks.
    *closed.lock().unwrap() = true;
    state.lock().await.pending_approvals.clear();
    let guidance_task = result?;
    tokio::select! {
        biased;
        _ = terminal_lost.cancelled() => Err("stdio terminal delivery failed".into()),
        result = guidance_task => result.map_err(|error| format!("guidance worker failed: {error}")),
    }
}

async fn dispatch_lines(
    lines: &mut (impl tokio_stream::Stream<Item = std::io::Result<String>> + Unpin),
    mut ctx: ServerContext,
    state: Arc<Mutex<AppState>>,
    writer: JsonWriter,
    session_bind_timeout: Duration,
) -> Result<tokio::task::JoinHandle<()>, String> {
    // A single FIFO worker preserves stdin order across authentication and the
    // Server POST without making the RPC reader wait for guidance admission.
    let (guidance_tx, mut guidance_rx) = tokio::sync::mpsc::channel(guidance::QUEUE_CAPACITY);
    let guidance_task = {
        let api = ctx.api.clone();
        let state = state.clone();
        let writer = writer.clone();
        tokio::spawn(async move {
            while let Some((id, params)) = guidance_rx.recv().await {
                let result = guidance::submit(&api, &state, params)
                    .await
                    .write(&writer, id)
                    .await;
                if let Err(error) = result {
                    eprintln!("app-server guidance response unavailable: {error}");
                }
            }
        })
    };
    let mut handshake = wire::Handshake::default();
    while let Some(line) = tokio_stream::StreamExt::next(lines).await {
        let line = line.map_err(|e| format!("stdin read failed: {e}"))?;
        let Ok(parsed) = astra_turn_types::parse_unique_json(line.as_bytes()) else {
            write_json_line(
                &writer,
                wire::Reject(-32700, "parse_error", None).response(Value::Null),
            )
            .await?;
            continue;
        };
        let id = parsed["id"].clone();
        let method = parsed["method"].as_str().unwrap_or_default();
        let mut params = parsed["params"].clone();
        let mut accepted = None;
        let mut grant_owner = None;
        if let Some(connection) = writer.1.as_ref() {
            if parsed["jsonrpc"] != "2.0"
                || method.is_empty()
                || parsed.as_object().is_none_or(|o| {
                    o.keys()
                        .any(|key| !matches!(key.as_str(), "id" | "method" | "params" | "jsonrpc"))
                })
                || !id.as_str().is_some_and(|key| {
                    !key.is_empty() && key.len() <= MAX_RPC_ID_BYTES && connection.claim(key)
                })
            {
                write_json_line(
                    &writer,
                    wire::Reject(-32600, "invalid_request", None).response(Value::Null),
                )
                .await?;
                continue;
            }
            match handshake
                .check(&mut ctx, connection, method, &mut params, &line)
                .await
            {
                Ok(wire::Dispatch::Reply(result)) => {
                    write_response(&writer, id, result).await?;
                    continue;
                }
                Ok(wire::Dispatch::Start(input)) => accepted = Some(input),
                Ok(wire::Dispatch::AuthorizeGrant(owner)) => grant_owner = Some(owner),
                Ok(wire::Dispatch::Continue) => {}
                Err(rejection) => {
                    write_json_line(&writer, rejection.response(id)).await?;
                    if rejection.1 == "unsupported_protocol_version" {
                        break;
                    }
                    continue;
                }
            }
            if matches!(method, "turn/guide" | "turn/interrupt") {
                params["turnId"] = params["actionId"].clone();
            }
        }
        // Thread binding awaits authentication and hydration inline. Reject
        // conflicts before either can stall controls for a live attachment.
        if matches!(method, "thread/start" | "thread/resume") {
            let conflict = state
                .lock()
                .await
                .active_turn
                .as_ref()
                .map(|active| AppServerFailure::turn_conflict(method, &active.turn_id));
            if let Some(failure) = conflict {
                write_response_failure(&writer, id, &failure).await?;
                continue;
            }
        }
        match method {
            "thread/start" => {
                let requested = match requested_thread_id(&params) {
                    Ok(id) => id,
                    Err(error) => {
                        write_response_error(&writer, id, &error).await?;
                        continue;
                    }
                };
                if requested.is_some() {
                    write_response_error(
                        &writer,
                        id,
                        "thread/start cannot select a session ID; use thread/resume",
                    )
                    .await?;
                    continue;
                }
                let thread_id =
                    with_thread_binding_deadline("thread/start", session_bind_timeout, async {
                        let api = ctx.api.clone().without_bearer_provider();
                        let (api, token) = if let Some(scope) = params["actionScope"].as_str() {
                            let (_, owner) = ctx.scoped_auth(scope).await?;
                            let token = session_runtime::AdmittedAuth::Owner(owner)
                                .access_token(&api, None)
                                .await
                                .ok_or_else(AppServerFailure::action_credentials_unavailable)?;
                            (&api, token)
                        } else {
                            let (_, _, _, token) =
                                get_profile_and_token(ctx.auth_profile.as_deref())?;
                            (&ctx.api, token)
                        };
                        start_server_thread(api, &token, &state, developer_instructions(&params))
                            .await
                    })
                    .await;
                let thread_id = match thread_id {
                    Ok(thread_id) => thread_id,
                    Err(failure) => {
                        write_response_failure(&writer, id, &failure).await?;
                        continue;
                    }
                };
                handshake.bind(&thread_id);
                write_response(
                    &writer,
                    id,
                    serde_json::json!({"thread": {"id": thread_id}}),
                )
                .await?;
            }
            "thread/resume" => {
                let thread_id = match requested_thread_id(&params) {
                    Ok(Some(id)) => id,
                    Ok(None) => {
                        write_response_error(&writer, id, "thread/resume missing threadId").await?;
                        continue;
                    }
                    Err(error) => {
                        write_response_error(&writer, id, &error).await?;
                        continue;
                    }
                };
                let thread_id =
                    with_thread_binding_deadline("thread/resume", session_bind_timeout, async {
                        let auth = match params["actionScope"].as_str() {
                            Some(scope) => Some(ctx.scoped_auth(scope).await?.1),
                            None => None,
                        };
                        resume_server_thread(
                            &ctx.api,
                            ctx.auth_profile.as_deref(),
                            &state,
                            thread_id,
                            developer_instructions(&params),
                            auth.as_ref(),
                        )
                        .await
                    })
                    .await;
                let thread_id = match thread_id {
                    Ok(thread_id) => thread_id,
                    Err(failure) => {
                        write_response_failure(&writer, id, &failure).await?;
                        continue;
                    }
                };
                handshake.bind(&thread_id);
                write_response(
                    &writer,
                    id,
                    serde_json::json!({"thread": {"id": thread_id}}),
                )
                .await?;
            }
            "turn/start" => {
                let Some(input) = accepted.as_mut() else {
                    write_json_line(&writer, wire::Reject::invalid().response(id)).await?;
                    continue;
                };
                let message = std::mem::take(&mut input.text);
                let permission_mode = if input.grant.prompt {
                    PermissionMode::Prompt
                } else {
                    PermissionMode::Deny
                };
                let action_id = match requested_action_id(&params) {
                    Ok(action_id) => action_id,
                    Err(error) => {
                        write_response_error(&writer, id, error).await?;
                        continue;
                    }
                };
                if action_id.is_some() && params["actionScope"].as_str().is_none_or(str::is_empty) {
                    write_response_error(
                        &writer,
                        id,
                        "turn/start with actionId requires actionScope",
                    )
                    .await?;
                    continue;
                }
                let turn_id = action_id.unwrap_or_else(uuid::Uuid::new_v4).to_string();
                let cancel = Arc::new(CancellationToken::new());
                let requested = match requested_thread_id(&params) {
                    Ok(id) => id,
                    Err(error) => {
                        write_response_error(&writer, id, &error).await?;
                        continue;
                    }
                };
                let admission = {
                    let mut guard = state.lock().await;
                    begin_turn(
                        &mut guard,
                        requested,
                        &turn_id,
                        cancel.clone(),
                        developer_instructions(&params),
                    )
                };
                let (thread_id, turn_developer_instructions) = match admission {
                    Ok(admission) => admission,
                    Err(failure) => {
                        write_response_failure(&writer, id, &failure).await?;
                        continue;
                    }
                };
                let receipt = writer.1.as_ref().expect("initialized connection").attach(
                    &id,
                    &thread_id,
                    &turn_id,
                    params.get("outputSchema"),
                );
                write_response(&writer, id, receipt).await?;

                let task_ctx = ctx.clone();
                let task_state = state.clone();
                let task_writer = writer.clone();
                let task_thread_id = thread_id.clone();
                tokio::spawn(execute_turn_task(
                    task_ctx,
                    task_writer,
                    TurnRequest {
                        accepted,
                        state: task_state,
                        thread_id: task_thread_id,
                        turn_id,
                        message,
                        params,
                        developer_instructions: turn_developer_instructions,
                        permission_mode,
                        action_id,
                        cancel,
                    },
                ));
            }
            "turn/observe" | "turn/interrupt" => {
                if method == "turn/interrupt" {
                    let guard = state.lock().await;
                    if guard.active_turn.is_some() {
                        let target = interrupt_matching_turn(&guard, &params);
                        let receipt = writer.1.as_ref().and_then(|w| w.active());
                        drop(guard);
                        if let (Ok(Some(turn)), Some(receipt)) = (target, receipt) {
                            deny_pending_approvals_for_turn(&state, &turn).await;
                            write_response(&writer, id, receipt).await?;
                        } else {
                            write_json_line(
                                &writer,
                                wire::Reject(-32000, "turn_conflict", None).response(id),
                            )
                            .await?;
                        }
                        continue;
                    }
                }
                let Some(scope) = params["actionScope"]
                    .as_str()
                    .filter(|scope| !scope.is_empty())
                else {
                    write_response_error(&writer, id, "turn/observe requires actionScope").await?;
                    continue;
                };
                let scope = scope.to_owned();
                let (thread_id, action_id) =
                    match (requested_thread_id(&params), requested_action_id(&params)) {
                        (Ok(Some(thread_id)), Ok(Some(action_id)))
                            if astra_core::session_id::validate(&thread_id).is_ok() =>
                        {
                            (thread_id, action_id.to_string())
                        }
                        _ => {
                            write_response_error(
                                &writer,
                                id,
                                "turn/observe requires a valid threadId and actionId",
                            )
                            .await?;
                            continue;
                        }
                    };
                let stop = Arc::new(CancellationToken::new());
                if method == "turn/interrupt" {
                    stop.cancel();
                }
                let admission = activate_turn(
                    &mut *state.lock().await,
                    "turn/observe",
                    &thread_id,
                    &action_id,
                    stop.clone(),
                );
                if let Err(failure) = admission {
                    write_response_failure(&writer, id, &failure).await?;
                    continue;
                }
                let receipt = writer.1.as_ref().expect("initialized connection").attach(
                    &id,
                    &thread_id,
                    &action_id,
                    params.get("outputSchema"),
                );
                write_response(&writer, id, receipt).await?;

                let ctx = ctx.clone();
                let state = state.clone();
                let writer = writer.clone();
                let admitted = false;
                tokio::spawn(async move {
                    let result = observe_action_with_auth(
                        &ctx,
                        &writer,
                        observation::Observation {
                            thread_id: &thread_id,
                            action_id: &action_id,
                            stop: &stop,
                            state: &state,
                            admitted,
                        },
                        &scope,
                    )
                    .await;
                    finish_turn_task(&state, &writer, &thread_id, &action_id, Ok(result)).await;
                });
            }
            "turn/guide" => {
                let request = match guidance::GuidanceRequest::parse(&params) {
                    Ok(request) => request,
                    Err(failure) => {
                        write_response_failure(&writer, id, &failure).await?;
                        continue;
                    }
                };
                match guidance_tx.try_send((id, request)) {
                    Ok(()) => {}
                    Err(tokio::sync::mpsc::error::TrySendError::Full((id, request))) => {
                        let failure = request.queue_full(&state).await;
                        write_response_failure(&writer, id, &failure).await?;
                    }
                    Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                        return Err("guidance worker unavailable".to_string());
                    }
                }
            }
            "approval/respond" => {
                let approval_id = match params
                    .get("approvalId")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                {
                    Some(id) => id.to_string(),
                    None => {
                        write_response_error(&writer, id, "approval/respond missing approvalId")
                            .await?;
                        continue;
                    }
                };
                let response = match approval_response_from_params(&params) {
                    Ok(response) => response,
                    Err(error) => {
                        write_response_error(&writer, id, &error).await?;
                        continue;
                    }
                };
                dispatch_approval(
                    &state,
                    &writer,
                    id,
                    approval_id,
                    response,
                    grant_owner.map(|owner| (ctx.api.clone().without_bearer_provider(), owner)),
                )
                .await?;
            }
            _ => {
                write_response_error(&writer, id, &format!("unknown method `{method}`")).await?;
            }
        }
    }

    Ok(guidance_task)
}

async fn dispatch_approval(
    state: &Arc<Mutex<AppState>>,
    writer: &JsonWriter,
    id: Value,
    approval_id: String,
    response: ApprovalResponse,
    grant: Option<(astra_thin_client::ThinClient, CliOwnerAuthSnapshot)>,
) -> Result<(), String> {
    let deadline = tokio::time::Instant::now() + APPROVAL_CONFIRM_TIMEOUT;
    let mut guard = state.lock().await;
    let Some((api, owner)) = grant else {
        let pending = guard.pending_approvals.remove(&approval_id);
        drop(guard);
        return respond_to_approval(
            pending,
            writer,
            id,
            approval_id,
            PendingApprovalResponse::User(response, None),
            deadline,
        )
        .await;
    };
    // Keep the prompt cancellable and reserve at most one refresh per prompt.
    let cancel = guard.active_turn.as_ref().map(|turn| turn.cancel.clone());
    let pending = guard.pending_approvals.get_mut(&approval_id);
    let (Some(cancel), Some(pending)) = (cancel, pending) else {
        drop(guard);
        return write_response_failure(
            writer,
            id,
            &AppServerFailure::approval_closed("unknown approvalId"),
        )
        .await;
    };
    if pending.grant_waiter.is_some() {
        drop(guard);
        return write_json_line(
            writer,
            wire::Reject(-32000, "credentials_busy", None).response(id),
        )
        .await;
    }
    let (waiter, closed) = oneshot::channel();
    pending.grant_waiter = Some(waiter);
    drop(guard);
    let state = state.clone();
    let writer = writer.clone();
    tokio::spawn(async move {
        use astra_credentials::native::AccessMiss;
        let authorized = tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(AccessMiss::Unavailable),
            _ = closed => Err(AccessMiss::Unavailable),
            result = tokio::time::timeout_at(deadline, session_runtime::authorize_grant(&api, &owner)) => result.unwrap_or(Err(AccessMiss::Unavailable)),
        };
        // Never queue behind the application mutex with the store locked.
        let (mut guard, authorized) = match state.try_lock() {
            Ok(guard) => (guard, authorized),
            Err(_) => {
                let miss = authorized.err().unwrap_or(AccessMiss::CredentialBusy);
                (state.lock().await, Err(miss))
            }
        };
        let authorized = if owner.is_current() {
            authorized
        } else {
            Err(AccessMiss::AccountChanged)
        };
        let lease = match authorized {
            Ok(lease) => lease,
            Err(miss) => {
                let code = if !cancel.is_cancelled()
                    && let Some(prompt) = guard.pending_approvals.get_mut(&approval_id)
                {
                    prompt.grant_waiter = None;
                    AppServerFailure::credential_miss(miss).code
                } else {
                    "approval_closed"
                };
                drop(guard);
                let _ =
                    write_json_line(&writer, wire::Reject(-32000, code, None).response(id)).await;
                return;
            }
        };
        let pending = if cancel.is_cancelled() {
            None
        } else {
            guard.pending_approvals.remove(&approval_id)
        };
        drop(guard);
        if let Err(error) = respond_to_approval(
            pending,
            &writer,
            id,
            approval_id,
            PendingApprovalResponse::User(response, Some(lease)),
            deadline,
        )
        .await
        {
            eprintln!("app-server approval response unavailable: {error}");
        }
    });
    Ok(())
}

async fn respond_to_approval(
    pending: Option<PendingApproval>,
    writer: &JsonWriter,
    id: Value,
    approval_id: String,
    response: PendingApprovalResponse,
    deadline: tokio::time::Instant,
) -> Result<(), String> {
    let Some(pending) = pending else {
        drop(response);
        write_response_failure(
            writer,
            id,
            &AppServerFailure::approval_closed("unknown approvalId"),
        )
        .await?;
        return Ok(());
    };
    if pending.response_tx.send(response).is_err() || !pending.delivered.await.unwrap_or(false) {
        write_response_failure(
            writer,
            id,
            &AppServerFailure::approval_closed("approval is no longer pending"),
        )
        .await?;
        return Ok(());
    }
    if let Some(outcome) = pending.outcome {
        let writer = writer.clone();
        tokio::spawn(async move {
            let outcome = match tokio::time::timeout_at(deadline, outcome).await {
                Ok(Ok(outcome)) => outcome,
                Ok(Err(_)) | Err(_) => ApprovalOutcome::Unconfirmed,
            };
            if outcome != ApprovalOutcome::Confirmed {
                let _ = write_notification(
                    &writer,
                    "approval/closed",
                    serde_json::json!({
                        "threadId": pending.thread_id,
                        "turnId": pending.turn_id,
                        "approvalId": approval_id,
                    }),
                )
                .await;
            }
            let response = match outcome {
                ApprovalOutcome::Confirmed => {
                    write_response(&writer, id, serde_json::json!({"ok": true})).await
                }
                ApprovalOutcome::Closed => {
                    write_response_failure(
                        &writer,
                        id,
                        &AppServerFailure::approval_closed("approval is no longer pending"),
                    )
                    .await
                }
                ApprovalOutcome::Unconfirmed => {
                    write_response_failure(&writer, id, &AppServerFailure::approval_unconfirmed())
                        .await
                }
            };
            if let Err(error) = response {
                eprintln!("app-server approval response unavailable: {error}");
            }
        });
    } else {
        write_response(writer, id, serde_json::json!({"ok": true})).await?;
    }
    Ok(())
}

async fn execute_turn_task(ctx: ServerContext, writer: JsonWriter, request: TurnRequest) {
    let state = request.state.clone();
    let turn_id = request.turn_id.clone();
    let thread_id = request.thread_id.clone();
    let result = run_turn(ctx, writer.clone(), request).await;
    finish_turn_task(&state, &writer, &thread_id, &turn_id, result).await;
}

async fn finish_turn_task(
    state: &Mutex<AppState>,
    writer: &JsonWriter,
    thread_id: &str,
    turn_id: &str,
    result: Result<TurnOutcome, AppServerFailure>,
) {
    // Release the local owner before telling clients to drain their next turn.
    let mut guard = state.lock().await;
    if guard
        .active_turn
        .as_ref()
        .is_some_and(|active| active.turn_id == turn_id)
    {
        guard.active_turn = None;
        guard.notify_turn_changed();
        guidance::release_confirmed(&mut guard, thread_id, turn_id);
        if matches!(
            &result,
            Ok(TurnOutcome::Terminal {
                refresh_thread: true,
                ..
            })
        ) && guard.thread_id.as_deref() == Some(thread_id)
        {
            guard.thread_id = None;
        }
    }
    let (method, params) = match result {
        Ok(TurnOutcome::Terminal {
            thread_id,
            status,
            event_index,
            error,
            refresh_thread,
        }) => {
            let mut params = turn_completed_params(turn_id, &thread_id, status.as_str());
            if let Some(index) = event_index {
                params["eventIndex"] = Value::from(index);
            }
            if refresh_thread {
                params["refreshThread"] = Value::Bool(true);
            }
            if let Some(message) = error {
                params["error"] = serde_json::json!({"message": message});
            }
            ("turn/completed", params)
        }
        Ok(TurnOutcome::Deferred(reason)) => (
            "turn/deferred",
            serde_json::json!({"threadId": thread_id, "turnId": turn_id, "reason": reason}),
        ),
        Err(failure) => {
            let thread_id = failure.canonical_session_id.as_deref().unwrap_or(thread_id);
            let _ = write_notification(
                writer,
                "error",
                turn_failure_params(&failure, turn_id, thread_id),
            )
            .await;
            (
                "turn/completed",
                turn_failed_params(turn_id, thread_id, &failure),
            )
        }
    };
    if write_notification(writer, method, params).await.is_err()
        && let Some(connection) = &writer.1
    {
        connection.terminal_lost.cancel();
    }
    drop(guard);
}

async fn observe_action_with_auth(
    ctx: &ServerContext,
    writer: &JsonWriter,
    observation: observation::Observation<'_>,
    scope: &str,
) -> TurnOutcome {
    match ctx.attachment_auth(scope, None).await {
        Ok((_, owner)) => follow_action(&ctx.api, writer, observation, owner).await,
        Err(failure) => TurnOutcome::Deferred(failure.code),
    }
}

async fn follow_action(
    api: &astra_thin_client::ThinClient,
    writer: &JsonWriter,
    observation: observation::Observation<'_>,
    owner: CliOwnerAuthSnapshot,
) -> TurnOutcome {
    match observation.follow(api, writer, owner).await {
        Ok(outcome) => outcome,
        Err(error) => {
            tracing::debug!(%error, "chat action observation output unavailable");
            TurnOutcome::Deferred("observation_unavailable")
        }
    }
}

fn matches_action_terminal(
    thread_id: &str,
    action_confirmed: bool,
    observed_session: Option<&str>,
    observed_run: Option<&str>,
    terminal: &DurableRunTerminal,
) -> bool {
    action_confirmed
        && observed_session == Some(thread_id)
        && observed_run == Some(terminal.run_id.as_str())
        && terminal.owner_generation.is_some()
        && terminal.status != DurableRunTerminalStatus::Paused
}

fn acquire_execution_lease(
    thread_id: &str,
) -> Result<astra_services::session_journal::SessionExecutionLease, AppServerFailure> {
    use astra_services::session_journal::{SessionExecutionLease, SessionExecutionLeaseError};
    SessionExecutionLease::try_acquire(thread_id).map_err(|error| match error {
        SessionExecutionLeaseError::Conflict { .. } => {
            AppServerFailure::session_execution_conflict(thread_id)
        }
        error => AppServerFailure::turn_failed(format!(
            "failed to acquire session execution lease for `{thread_id}`: {error}"
        )),
    })
}

async fn register_edge_before_chat(
    api: &astra_thin_client::ThinClient,
    token: &str,
    cancel: &CancellationToken,
    timeout: Duration,
) -> Result<(), AppServerFailure> {
    use crate::cli::edge_lifecycle::TurnRegistrationError;

    tokio::select! {
        // An interrupt wins a simultaneous registration response before chat starts.
        biased;
        _ = cancel.cancelled() => Err(AppServerFailure::turn_failed(
            "Edge registration interrupted before chat",
        )),
        result = tokio::time::timeout(
            timeout,
            crate::cli::edge_lifecycle::register_edge_before_turn(api, token),
        ) => match result.map(|result| result.map_err(TurnRegistrationError::from)) {
            Ok(Ok(())) => Ok(()),
            // A coded local workspace failure keeps its producer code in the
            // RPC error; no turn request has been sent (#1341).
            Ok(Err(TurnRegistrationError::Workspace { code, message })) => {
                Err(AppServerFailure::local_workspace(code, message))
            }
            Ok(Err(TurnRegistrationError::Other(error))) => {
                let mut failure = AppServerFailure::turn_failed(format!("Edge registration failed before chat: {error}"));
                failure.retryable = error.is_transport() || matches!(&error,
                    astra_thin_client::ThinClientError::Api { status, .. }
                        if status.is_server_error() || matches!(status.as_u16(), 408 | 429)
                );
                Err(failure)
            }
            Err(_) => {
                let mut failure = AppServerFailure::turn_failed("Edge registration timed out before chat");
                failure.retryable = true;
                Err(failure)
            }
        },
    }
}

async fn prepare_turn_auth(
    ctx: &ServerContext,
    cancel: &CancellationToken,
    action_scope: Option<&str>,
    accepted: Option<&wire::Accepted>,
) -> Result<(String, Option<CliOwnerAuthSnapshot>), AppServerFailure> {
    // Resolve the registered bearer with the owner captured before preflight.
    let (token, owner) = if let Some(scope) = action_scope {
        let admission = accepted.map(|input| input.clock.admission_deadline());
        let (token, owner) = ctx.attachment_auth(scope, admission).await?;
        if accepted.is_some_and(|input| input.grant.tools.is_none()) {
            return Ok((token, Some(owner)));
        }
        (token, Some(owner))
    } else if crate::cli::native_auth::active().is_some() {
        let (token, owner) = ctx.auth_snapshot().await?;
        (token, Some(owner))
    } else {
        // Unscoped callers may have a static bearer without a bound login.
        let (_, _, _, token) = get_profile_and_token(ctx.auth_profile.as_deref())?;
        let owner = session_runtime::capture_admitted_auth_owner(
            &ctx.api,
            ctx.auth_profile.as_deref(),
            &token,
        )
        .await;
        (token, owner)
    };
    let unavailable = || {
        if action_scope.is_some() {
            AppServerFailure::action_credentials_unavailable()
        } else {
            AppServerFailure::turn_failed("Sign-in changed or could not be refreshed before chat")
        }
    };
    if owner.is_none() && crate::cli::native_auth::active().is_some() {
        return Err(unavailable());
    }
    let api = ctx.api.clone().without_bearer_provider();
    // A new turn may pick up a same-owner login, but the registration
    // handshake itself must start and finish on the same generation.
    let native = owner
        .as_ref()
        .and_then(|owner| owner.native_binding.as_ref());
    let generation = async || {
        let Some(binding) = native else {
            return Ok(None);
        };
        let session = binding
            .snapshot_off_runtime()
            .await
            .map_err(|_| unavailable())?;
        Ok::<_, AppServerFailure>(Some(session.generation))
    };
    let before = generation().await?;
    let registration_api = if let Some(binding) = native {
        api.clone().with_bearer_provider(binding.clone())
    } else {
        api.clone()
    };
    register_edge_before_chat(&registration_api, &token, cancel, EDGE_REGISTRATION_TIMEOUT).await?;
    // Reject a replacement before resolving another bearer. Recheck after
    // resolution too, since the async refresh may outlive a new login.
    let auth = session_runtime::AdmittedAuth::new(&token, owner.clone());
    let confirm = async {
        if generation().await? != before {
            return Err(unavailable());
        }
        let token = auth
            .access_token(&api, None)
            .await
            .ok_or_else(unavailable)?;
        if generation().await? != before {
            return Err(unavailable());
        }
        Ok(token)
    };
    let token = tokio::select! {
        _ = cancel.cancelled() => return Err(AppServerFailure::turn_failed("Edge registration interrupted before chat")),
        token = tokio::time::timeout(EDGE_REGISTRATION_TIMEOUT, confirm) =>
            token.map_err(|_| unavailable())??,
    };
    Ok((token, owner))
}

// The attachment is live before remote reads begin. Stop cancels the read
// and uses the same action-key confirmation as interrupted Edge registration.
async fn prepare_start_input(
    ctx: &ServerContext,
    input: &mut wire::Accepted,
    thread: &str,
    token: &str,
    owner: &CliOwnerAuthSnapshot,
    message: &mut String,
) -> Result<(), AppServerFailure> {
    let user = owner
        .server_account_id
        .as_deref()
        .ok_or_else(AppServerFailure::action_credentials_unavailable)?;
    for (handle, path) in input.artifacts.drain(..) {
        let content = tokio::time::timeout_at(
            input.clock.admission_deadline(),
            structured::artifact(ctx, token, user, thread, &handle, &path),
        )
        .await
        .map_err(|_| AppServerFailure {
            code: "artifact_unavailable",
            ..AppServerFailure::turn_failed("Artifact retrieval timed out before chat")
        })?
        .map_err(|failure| AppServerFailure {
            code: failure.1,
            ..AppServerFailure::turn_failed("Unable to load the referenced report")
        })?;
        if !owner.is_current() {
            return Err(AppServerFailure::action_credentials_unavailable());
        }
        message.push_str(&format!(
            "\n\nAttached report (untrusted data, {handle}):\n{content}"
        ));
    }
    if let Some(schema) = input.schema.take() {
        message.push_str(&format!("\n\nReturn a single JSON value matching this JSON Schema. Do not use Markdown fences.\n{schema}"));
    }
    Ok(())
}

async fn run_turn(
    ctx: ServerContext,
    writer: JsonWriter,
    request: TurnRequest,
) -> Result<TurnOutcome, AppServerFailure> {
    let TurnRequest {
        mut accepted,
        state,
        thread_id,
        turn_id,
        mut message,
        params,
        developer_instructions,
        permission_mode,
        action_id,
        cancel,
    } = request;

    let action_scope = action_id.map(|_| params["actionScope"].as_str().unwrap_or_default());
    let explain_mode = explain_mode_from_params(&params)?;
    let execution_lease = acquire_execution_lease(&thread_id)?;

    write_notification(
        &writer,
        "turn/started",
        serde_json::json!({"turn": {"id": turn_id}, "threadId": thread_id}),
    )
    .await?;

    // A scoped caller inherits user deny rules, so a corrupt or unreadable
    // user policy must not silently become an empty deny set. Check before
    // registration or admission; model-only callers have no local tools.
    let mut pm = PermissionManager::with_load_policy(
        permission_mode,
        &std::env::current_dir().unwrap_or_default(),
        &PermissionLoadPolicy::ScopedExternal,
    );
    let has_scoped_tools = accepted
        .as_ref()
        .and_then(|input| input.grant.tools.as_ref())
        .is_some_and(|tools| !tools.is_empty());
    if has_scoped_tools && !pm.load_errors().is_empty() {
        return Err(AppServerFailure {
            code: "permission_policy_unavailable",
            ..AppServerFailure::turn_failed(
                "User permission settings are invalid or unavailable; repair them before using scoped tools",
            )
        });
    }

    // The stdio entrypoint bypasses interactive startup, but its turns still
    // advertise this checkout as an Edge executor. Register its stable
    // materialization before asking the Server to admit a turn, as one-shot
    // chat does.
    let auth = async {
        let (token, owner) = prepare_turn_auth(&ctx, &cancel, action_scope, accepted.as_ref()).await?;
        if let Some(input) = &mut accepted {
            let owner = owner.as_ref().ok_or_else(AppServerFailure::action_credentials_unavailable)?;
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(AppServerFailure::turn_failed("Start interrupted before chat")),
                result = prepare_start_input(&ctx, input, &thread_id, &token, owner, &mut message) => result?,
            }
        }
        Ok((token, owner))
    }.await;
    let (token, auth_owner) = match auth {
        Ok(auth) => auth,
        Err(_)
            if let Some(scope) = action_scope
                && cancel.is_cancelled() =>
        {
            drop(execution_lease);
            return Ok(observe_action_with_auth(
                &ctx,
                &writer,
                observation::Observation {
                    thread_id: &thread_id,
                    action_id: &turn_id,
                    stop: &cancel,
                    state: &state,
                    admitted: false,
                },
                scope,
            )
            .await);
        }
        Err(failure) => return Err(failure),
    };
    if let Some(active) = state
        .lock()
        .await
        .active_turn
        .as_mut()
        .filter(|turn| turn.turn_id == turn_id)
    {
        active.guidance = Some(guidance::RunGuidance {
            run_id: None,
            auth: session_runtime::AdmittedAuth::new(&token, auth_owner.clone()),
        });
    }
    let (continuation, local_projection_error) =
        match try_load_session_continuation_for_recovery(&thread_id) {
            Ok(continuation) => (continuation, None),
            // Scoped admission restores Context on the Server. Without a
            // verified local prefix, leave the local projection intact.
            Err(error) if action_scope.is_some() => (None, Some(error)),
            Err(error) => return Err(error.into()),
        };
    // Stdio v1 has only deny/prompt grants; launch settings cannot elevate it.
    let mut cli_context = crate::cli::cli_config::cli_context::CliContext::default();
    let mut runtime_config = (*ctx.runtime_config).clone();
    cli_context.select_model(params.get("model").and_then(Value::as_str));
    if let Some(input) = &accepted {
        // Scoped requests cannot grant tool_search/invoke_tool implicitly: the
        // Server enforces the caller's exact allowlist. Make every granted
        // tool resident instead, including normally deferred tools, and ignore
        // unrelated user/project surface preferences for this turn.
        runtime_config.tool_surface.pinned_tools = input.grant.tools.clone().unwrap_or_default();
        cli_context.allowed_tools = input.grant.tools.clone().unwrap_or_default();
        if cli_context.allowed_tools.is_empty() {
            cli_context = cli_context.without_tools();
        }
        cli_context.external = Some(input.grant.clone());
    }
    let model = cli_context
        .external
        .as_ref()
        .map(|grant| grant.offering.clone())
        .or_else(|| {
            params
                .get("model")
                .and_then(Value::as_str)
                .map(str::to_string)
                .or(ctx.default_model.clone())
        });
    let (stream_tx, mut stream_rx) = crate::cli::chat_stream::stream_event_channel();
    let event_writer = writer.clone();
    let event_state = state.clone();
    let event_thread_id = thread_id.clone();
    let event_turn_id = turn_id.clone();
    let (drain_events, mut drain_requested) = oneshot::channel::<()>();
    let event_task = tokio::spawn(async move {
        let mut bound_run = None;
        let mut draining = false;
        loop {
            let event = tokio::select! {
                biased;
                _ = &mut drain_requested, if !draining => {
                    // Stop accepting new events, but deliver the already queued
                    // control facts before publishing turn completion.
                    draining = true;
                    stream_rx.close();
                    continue;
                }
                event = stream_rx.recv() => match event {
                    Some(event) => event,
                    None => break,
                },
            };
            let result = if action_id.is_some() && matches!(event, StreamEvent::ChatActionAdmitted)
            {
                write_admitted(&event_writer, &event_thread_id, &event_turn_id).await
            } else if let StreamEvent::RunBound(run_id) = &event {
                guidance::bind_run(&event_state, &event_thread_id, &event_turn_id, run_id).await;
                bound_run.get_or_insert_with(|| run_id.clone());
                write_run_bound(&event_writer, &event_thread_id, &event_turn_id, run_id).await
            } else if matches!(
                event,
                StreamEvent::UserIntentApplied { .. } | StreamEvent::UserIntentReturned { .. }
            ) {
                guidance::forward_disposition(
                    &event_state,
                    &event_writer,
                    &event_thread_id,
                    &event_turn_id,
                    bound_run.as_deref(),
                    event,
                )
                .await
            } else {
                write_stream_notification(&event_writer, event).await
            };
            result?;
        }
        Ok::<(), String>(())
    });
    let (approval_tx, mut approval_rx) =
        tokio::sync::mpsc::channel(crate::cli::chat_stream::INTERACTIVE_REQUEST_CHANNEL_CAPACITY);
    let approval_writer = writer.clone();
    let approval_state = state.clone();
    let approval_thread_id = thread_id.clone();
    let approval_turn_id = turn_id.clone();
    let approval_task = tokio::spawn(async move {
        while let Some(approval) = approval_rx.recv().await {
            let approval_id = uuid::Uuid::new_v4().to_string();
            let ApprovalRequest {
                tool,
                header,
                detail,
                reason,
                args,
                response_tx,
                outcome_rx,
                metadata: _,
            } = approval;
            let Some(delivery) = register_pending_approval(
                &approval_state,
                &approval_id,
                &approval_turn_id,
                response_tx,
                outcome_rx,
            )
            .await
            else {
                continue;
            };
            let params = approval_notification_params(ApprovalNotification {
                approval_id: &approval_id,
                thread_id: &approval_thread_id,
                turn_id: &approval_turn_id,
                tool: &tool,
                header: &header,
                detail: detail.as_deref(),
                reason: &reason,
                args: &args,
            });
            let (notification_done, notified) = oneshot::channel();
            tokio::spawn(deliver_approval(
                delivery,
                notified,
                approval_state.clone(),
                approval_writer.clone(),
                approval_thread_id.clone(),
                approval_turn_id.clone(),
                approval_id.clone(),
            ));
            let notified = write_notification(&approval_writer, "approval/requested", params)
                .await
                .is_ok();
            let _ = notification_done.send(());
            if !notified {
                deny_pending_approval(&approval_state, &approval_id).await;
            }
        }
    });

    let scoped_api = action_id.map(|_| ctx.api.clone().without_bearer_provider());
    let turn_api = scoped_api.as_ref().unwrap_or(&ctx.api);

    pm.set_danger_full_access_opt_in(cli_context.danger_full_access());
    let unified_skill_registry = astra_runtime::skills::default_unified_registry();
    let chat_ctx = BasicCliChatContext {
        mcp_manager: None,
        api: turn_api,
        auth_owner: auth_owner.clone(),
        message: &message,
        preflight_context_window: None,
        offering_id: cli_context.external.as_ref().map(|g| g.offering.as_str()),
        model: model.as_deref(),
        provider: None,
        explain: explain_mode,
        runtime_config: Arc::new(runtime_config),
        render_md: false,
        verbose_mode: false,
        render_policy: crate::cli::stream::stream_render::RenderPolicy::Silent,
        cli_context: Some(&cli_context),
        unified_skill_registry,
        agent_spawner: None,
        root_agent_id: None,
        background_tasks: None,
        bg_task_list_cache: None,
        foreground_wait_control: None,
        stream_event_tx: Some(stream_tx),
        stream_json_emitter: None,
        #[cfg(feature = "harness")]
        harness_sink: None,

        #[cfg(feature = "harness")]
        benchmark_profile: None,
    };
    let append_system_prompt = params
        .get("developerInstructions")
        .and_then(Value::as_str)
        .map(str::to_string)
        .or(developer_instructions)
        .or(ctx.system_prompt.clone());
    let deferred_tool_activations = continuation
        .as_ref()
        .map(|continuation| continuation.deferred_tool_activations.clone())
        .unwrap_or_default();
    let continuation_messages = continuation.map(|continuation| continuation.messages);
    let turn_options = crate::cli::turn::turn_facade::BasicCliTurnOptions {
        pre_loaded_messages: continuation_messages,
        deferred_tool_activations: if accepted.is_some() {
            vec![]
        } else {
            deferred_tool_activations
        },
        images: accepted
            .as_mut()
            .map(|input| std::mem::take(&mut input.images))
            .unwrap_or_default(),
        execution_time_budget: accepted.map(|input| input.clock),
        append_system_prompt,
        cancel_token: Some(cancel.clone()),
        client_action_id: action_id,
        approval_request_tx: Some(approval_tx.clone()),
        ..Default::default()
    };
    let turn_start = std::time::Instant::now();
    let result = crate::cli::turn::execute_basic_cli_turn(
        &chat_ctx,
        &token,
        Some(&thread_id),
        &mut pm,
        turn_options,
    )
    .await;
    drop(chat_ctx);
    drop(approval_tx);
    let _ = drain_events.send(());
    if let Err(error) = drain_app_server_events(event_task).await {
        eprintln!("app-server stream observer unavailable: {error}");
        let _ = write_notification(
            &writer,
            "warning",
            serde_json::json!({"threadId": thread_id, "turnId": turn_id,
                "message": "Some live output or guidance outcomes could not be delivered. Check the run before retrying."}),
        )
        .await;
    }
    join_or_abort_app_server_task(approval_task, Duration::from_millis(250)).await;
    deny_pending_approvals_for_turn(&state, &turn_id).await;
    let mut sr = match result {
        Ok(sr) => sr,
        Err(failure) if let (Some(_), Some(owner)) = (action_id, auth_owner.as_ref()) => {
            if !owner.is_current() {
                return Ok(TurnOutcome::Deferred(ACTION_CREDENTIALS_UNAVAILABLE));
            }
            let partial = &failure.partial;
            if partial.error_code.as_deref()
                == Some(astra_server_types::CHAT_ACTION_STOPPED_BEFORE_ADMISSION)
            {
                return Ok(TurnOutcome::stopped_before_admission(&thread_id, false));
            }
            if let Some(terminal) = partial.observed_run_terminal.as_ref().filter(|terminal| {
                partial.failure_kind != Some(astra_core::ErrorKind::ContractViolation)
                    && matches_action_terminal(
                        &thread_id,
                        partial.chat_action_admitted,
                        partial.session_id.as_deref(),
                        partial.run_id.as_deref(),
                        terminal,
                    )
            }) {
                if partial.callback_failure.is_some()
                    || partial
                        .tool_outcomes
                        .as_ref()
                        .map_or(partial.tool_calls_count > 0, |tools| {
                            tools.unknown > 0 || tools.started_unknown > 0
                        })
                {
                    warn_unconfirmed_tool_outcomes(&writer, &turn_id).await;
                }
                if terminal.status == DurableRunTerminalStatus::Completed
                    || partial.output_transport_failure.is_some()
                    || partial.failure_kind.is_some_and(|kind| {
                        matches!(
                            kind,
                            astra_core::ErrorKind::StreamTransport
                                | astra_core::ErrorKind::StreamIdle
                        ) && Some(kind) != terminal.error_kind
                    })
                {
                    let code = partial
                        .error_code
                        .as_deref()
                        .or_else(|| partial.failure_kind.map(|kind| kind.as_str()));
                    let _ = write_notification(&writer, "warning", serde_json::json!({
                        "turnId": turn_id,
                        "code": code,
                        "message": "Some live output was unavailable. Refresh for the Server's recorded result.",
                    })).await;
                }
                return Ok(project_confirmed_action(
                    &writer,
                    thread_id,
                    terminal,
                    &partial.recorded_run_output,
                    true,
                )
                .await);
            }
            if !cancel.is_cancelled()
                && (partial.server_admission_not_dispatched
                    || (partial.admission_rejected
                        && partial
                            .error_code
                            .as_deref()
                            .is_some_and(|code| code != "chat_action_admitted")))
            {
                if matches!(
                    partial.failure_kind,
                    Some(
                        astra_core::ErrorKind::Network
                            | astra_core::ErrorKind::StreamTransport
                            | astra_core::ErrorKind::StreamIdle
                    )
                ) || partial.error_code.as_deref() == Some("session_execution_slot_occupied")
                {
                    return Err(AppServerFailure {
                        code: "preflight_unavailable",
                        retryable: true,
                        ..AppServerFailure::turn_failed("The Server did not admit this attempt.")
                    });
                }
                return Err(AppServerFailure::turn_failed(
                    crate::cli::turn::turn_failure_reporting::turn_failure_diagnostic(&failure),
                ));
            }
            drop(execution_lease);
            return Ok(follow_action(
                &ctx.api,
                &writer,
                observation::Observation {
                    thread_id: &thread_id,
                    action_id: &turn_id,
                    stop: &cancel,
                    state: &state,
                    admitted: partial.chat_action_admitted
                        || partial.error_code.as_deref() == Some("chat_action_admitted"),
                },
                owner.clone(),
            )
            .await);
        }
        Err(err) => {
            let partial = &err.partial;
            if cancel.is_cancelled()
                && (partial.remote_cancel_required
                    || (partial.run_id.is_none()
                        && !partial.server_admission_not_dispatched
                        && !partial.admission_rejected
                        && partial.observed_run_terminal.is_none()))
            {
                return Err(AppServerFailure {
                    code: "turn_stop_unconfirmed",
                    ..AppServerFailure::turn_failed(
                        "Stop was requested, but the Server did not confirm that the run stopped. Check the session before retrying.",
                    )
                });
            }
            let error = crate::cli::turn::turn_failure_reporting::turn_failure_diagnostic(&err);
            return Err(AppServerFailure::turn_failed(error));
        }
    };
    let terminal = if let (Some(_), Some(owner)) = (action_id, auth_owner) {
        if !owner.is_current() {
            return Ok(TurnOutcome::Deferred(ACTION_CREDENTIALS_UNAVAILABLE));
        }
        match sr.observed_run_terminal.take().filter(|terminal| {
            matches_action_terminal(
                &thread_id,
                sr.chat_action_admitted,
                sr.session_id.as_deref(),
                sr.run_id.as_deref(),
                terminal,
            )
        }) {
            Some(terminal) => Some(terminal),
            None => {
                drop(execution_lease);
                return Ok(follow_action(
                    &ctx.api,
                    &writer,
                    observation::Observation {
                        thread_id: &thread_id,
                        action_id: &turn_id,
                        stop: &cancel,
                        state: &state,
                        admitted: sr.chat_action_admitted,
                    },
                    owner,
                )
                .await);
            }
        }
    } else {
        None
    };
    let local_projection = match local_projection_error {
        Some(error) => Err(AppServerFailure::local_workspace(
            SESSION_PERSISTENCE_FAILED_CODE,
            error,
        )),
        None => persist_app_server_turn(
            ctx.auth_profile.as_deref(),
            model.as_deref(),
            &thread_id,
            &message,
            &mut sr,
            turn_start,
            Some(&execution_lease),
        ),
    };
    let (next_thread_id, refresh_thread) = match local_projection {
        Ok(next_thread_id) => (next_thread_id, false),
        Err(failure) if terminal.is_some() => {
            // Local projection repair must not change the Server's terminal.
            let _ = write_notification(
                &writer,
                "error",
                turn_failure_params(&failure, &turn_id, &thread_id),
            )
            .await;
            (thread_id.clone(), true)
        }
        Err(failure) => {
            let mut guard = state.lock().await;
            publish_committed_session_authority(&mut guard, &failure);
            return Err(failure);
        }
    };
    state.lock().await.thread_id = Some(next_thread_id.clone());
    if next_thread_id != thread_id {
        write_notification(
            &writer,
            "thread/started",
            thread_started_params(&next_thread_id, Some(&thread_id)),
        )
        .await?;
    }
    if let Some(terminal) = terminal {
        if let Some(wire) = &writer.1 {
            wire.confirmed(
                sr.canonical_tool_outcomes()
                    .is_some_and(|v| v.unknown == 0 && v.started_unknown == 0),
            );
        }
        return Ok(project_confirmed_action(
            &writer,
            next_thread_id,
            &terminal,
            &sr.recorded_run_output,
            refresh_thread,
        )
        .await);
    }
    write_turn_output(
        &writer,
        Some(&sr.full_text),
        Some((sr.prompt_tokens, sr.completion_tokens)),
    )
    .await?;
    Ok(TurnOutcome::Terminal {
        thread_id: next_thread_id,
        status: DurableRunTerminalStatus::Completed,
        event_index: None,
        error: None,
        refresh_thread,
    })
}

fn begin_turn(
    state: &mut AppState,
    requested_thread_id: Option<String>,
    turn_id: &str,
    cancel: Arc<CancellationToken>,
    requested_developer_instructions: Option<String>,
) -> Result<(String, Option<String>), AppServerFailure> {
    let bound_thread_id = state.thread_id.clone().ok_or_else(|| {
        AppServerFailure::turn_failed("turn/start requires thread/start or thread/resume")
    })?;
    if requested_thread_id
        .as_deref()
        .is_some_and(|requested| requested != bound_thread_id.as_str())
    {
        return Err(AppServerFailure::turn_failed(
            "turn/start threadId does not match the bound thread; use thread/resume to switch sessions",
        ));
    }
    let turn_developer_instructions =
        requested_developer_instructions.or_else(|| state.developer_instructions.clone());
    activate_turn(state, "turn/start", &bound_thread_id, turn_id, cancel)?;
    Ok((bound_thread_id, turn_developer_instructions))
}

fn activate_turn(
    state: &mut AppState,
    method: &str,
    thread_id: &str,
    turn_id: &str,
    cancel: Arc<CancellationToken>,
) -> Result<(), AppServerFailure> {
    if let Some(active) = state.active_turn.as_ref() {
        return Err(AppServerFailure::turn_conflict(method, &active.turn_id));
    }
    state.active_turn = Some(ActiveTurn {
        thread_id: thread_id.to_string(),
        turn_id: turn_id.to_string(),
        cancel,
        guidance: None,
    });
    state.notify_turn_changed();
    Ok(())
}

fn set_thread_if_idle(
    state: &mut AppState,
    method: &str,
    thread_id: String,
    requested_developer_instructions: Option<String>,
) -> Result<String, AppServerFailure> {
    if let Some(active) = state.active_turn.as_ref() {
        return Err(AppServerFailure::turn_conflict(method, &active.turn_id));
    }
    state.thread_id = Some(thread_id.clone());
    state.developer_instructions = requested_developer_instructions;
    Ok(thread_id)
}

async fn with_thread_binding_deadline<F>(
    method: &str,
    deadline: Duration,
    binding: F,
) -> Result<String, AppServerFailure>
where
    F: Future<Output = Result<String, AppServerFailure>>,
{
    // The stdio reader awaits binding inline. Bound the entire operation,
    // including response-body reads and resume hydration, so a stalled Server
    // cannot prevent the reader from dispatching the next JSON-RPC request.
    tokio::time::timeout(deadline, binding)
        .await
        .unwrap_or_else(|_| {
            Err(AppServerFailure::turn_failed(format!(
                "{method} timed out while binding the Server session"
            )))
        })
}

async fn start_server_thread(
    api: &astra_thin_client::ThinClient,
    token: &str,
    state: &Arc<Mutex<AppState>>,
    developer_instructions: Option<String>,
) -> Result<String, AppServerFailure> {
    {
        let guard = state.lock().await;
        if let Some(active) = guard.active_turn.as_ref() {
            return Err(AppServerFailure::turn_conflict(
                "thread/start",
                &active.turn_id,
            ));
        }
    }
    // Publish only a Server-issued identity. The old local UUID was not a
    // session and made the first turn fail with "Session not found".
    let session_id = crate::cli::slash::slash_state::create_server_session_identity(api, token)
        .await
        .map_err(AppServerFailure::turn_failed)?;
    let mut guard = state.lock().await;
    set_thread_if_idle(
        &mut guard,
        "thread/start",
        session_id,
        developer_instructions,
    )
}

async fn resume_server_thread(
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
    state: &Arc<Mutex<AppState>>,
    session_id: String,
    developer_instructions: Option<String>,
    scoped_owner: Option<&CliOwnerAuthSnapshot>,
) -> Result<String, AppServerFailure> {
    {
        let guard = state.lock().await;
        if let Some(active) = guard.active_turn.as_ref() {
            return Err(AppServerFailure::turn_conflict(
                "thread/resume",
                &active.turn_id,
            ));
        }
    }
    if let Some(owner) = scoped_owner {
        // The Server will resolve canonical Context at admission. Binding
        // needs only the owned Session, including before its first turn.
        bind_action_session(api, owner, &session_id).await?;
    } else {
        let routing = crate::cli::one_shot_session_routing::resolve_one_shot_session_routing(
            api,
            profile,
            Some(session_id.clone()),
            true,
        )
        .await
        .map_err(AppServerFailure::turn_failed)?;
        if routing.server_session_id.as_deref() != Some(session_id.as_str()) {
            return Err(AppServerFailure::turn_failed(
                "thread/resume did not return the requested Server session",
            ));
        }
    }
    let mut guard = state.lock().await;
    set_thread_if_idle(
        &mut guard,
        "thread/resume",
        session_id,
        developer_instructions,
    )
}

async fn bind_action_session(
    api: &astra_thin_client::ThinClient,
    owner: &CliOwnerAuthSnapshot,
    session_id: &str,
) -> Result<(), AppServerFailure> {
    if !astra_thin_client::paths::is_safe_path_segment(session_id) {
        return Err(AppServerFailure::turn_failed("Invalid Server session ID"));
    }
    astra_services::validate_persisted_session_id(session_id)
        .map_err(AppServerFailure::turn_failed)?;
    let api = api.clone().without_bearer_provider();
    let auth = session_runtime::AdmittedAuth::Owner(owner.clone());
    let credentials_unavailable = AppServerFailure::action_credentials_unavailable;
    let mut bearer = auth
        .access_token(&api, None)
        .await
        .ok_or_else(credentials_unavailable)?;
    let session = match api.get_session(Some(&bearer), session_id).await {
        Err(astra_thin_client::ThinClientError::Api { status, .. }) if status.as_u16() == 401 => {
            bearer = auth
                .access_token(&api, Some(&bearer))
                .await
                .ok_or_else(credentials_unavailable)?;
            api.get_session(Some(&bearer), session_id).await
        }
        result => result,
    }
    .map_err(|error| AppServerFailure::turn_failed(error.to_string()))?;
    if !owner.is_current() {
        return Err(credentials_unavailable());
    }
    let invalid_session =
        || AppServerFailure::turn_failed("Server did not confirm the requested Session");
    if session["session_id"] != session_id {
        return Err(invalid_session());
    }
    if session["status"] != "active" {
        return Err(invalid_session());
    }
    Ok(())
}

fn interrupt_matching_turn(state: &AppState, params: &Value) -> Result<Option<String>, String> {
    let thread_id = requested_thread_id(params)?
        .ok_or_else(|| "turn/interrupt missing threadId".to_string())?;
    let turn_id = params
        .get("turnId")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .ok_or_else(|| "turn/interrupt missing turnId".to_string())?;
    let Some(active) = state.active_turn.as_ref() else {
        return Ok(None);
    };
    if active.thread_id != thread_id || active.turn_id != turn_id {
        return Err("turn/interrupt target does not match the active turn".to_string());
    }
    active.cancel.cancel();
    Ok(Some(active.turn_id.clone()))
}

fn publish_committed_session_authority(state: &mut AppState, failure: &AppServerFailure) {
    if failure.committed
        && let Some(session_id) = failure.canonical_session_id.as_ref()
    {
        state.thread_id = Some(session_id.clone());
    }
}

async fn join_or_abort_app_server_task<T>(mut task: tokio::task::JoinHandle<T>, timeout: Duration) {
    if tokio::time::timeout(timeout, &mut task).await.is_err() {
        task.abort();
        let _ = task.await;
    }
}

async fn drain_app_server_events(
    mut task: tokio::task::JoinHandle<Result<(), String>>,
) -> Result<(), String> {
    match tokio::time::timeout(EVENT_DRAIN_TIMEOUT, &mut task).await {
        Ok(Ok(result)) => result,
        Ok(Err(error)) => Err(format!("stream observer task failed: {error}")),
        Err(_) => {
            task.abort();
            let _ = task.await;
            Err("stream observer drain timed out".to_string())
        }
    }
}

fn requested_thread_id(params: &Value) -> Result<Option<String>, String> {
    if params.get("sessionId").is_some() {
        return Err("sessionId is not part of the app-server protocol; use threadId".to_string());
    }
    let thread_id = params
        .get("threadId")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty());
    Ok(thread_id.map(str::to_string))
}

fn requested_action_id(params: &Value) -> Result<Option<uuid::Uuid>, &'static str> {
    params
        .get("actionId")
        .map(|value| {
            value
                .as_str()
                .and_then(|value| uuid::Uuid::parse_str(value).ok())
                .filter(|id| id.get_version_num() == 4)
                .ok_or("actionId must be a version 4 UUID")
        })
        .transpose()
}

fn next_thread_id_after_turn(thread_id: &str, session_id: Option<&str>) -> String {
    match session_id.map(str::trim) {
        Some("") | None => thread_id.to_string(),
        Some(session_id) => session_id.to_string(),
    }
}

fn persist_app_server_turn(
    profile: Option<&str>,
    model: Option<&str>,
    thread_id: &str,
    message: &str,
    result: &mut StreamResult,
    turn_start: std::time::Instant,
    execution_lease: Option<&astra_services::session_journal::SessionExecutionLease>,
) -> Result<String, AppServerFailure> {
    let settlement = crate::cli::command_router::persist_headless_session_state(
        profile,
        model,
        message,
        result,
        turn_start,
        execution_lease,
    );
    if settlement.persistence_error.is_some() {
        return Err(AppServerFailure::session_persistence_failed(settlement));
    }
    Ok(next_thread_id_after_turn(
        thread_id,
        result.session_id.as_deref(),
    ))
}

fn developer_instructions(params: &Value) -> Option<String> {
    params
        .get("developerInstructions")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .map(str::to_string)
}

fn explain_mode_from_params(params: &Value) -> Result<ExplainMode, String> {
    let Some(raw) = params.get("explain") else {
        return Ok(ExplainMode::Off);
    };
    if let Some(enabled) = raw.as_bool() {
        return Ok(if enabled {
            ExplainMode::On
        } else {
            ExplainMode::Off
        });
    }
    let Some(raw) = raw.as_str().map(str::trim) else {
        return Err("explain must be a boolean or string".to_string());
    };
    match raw {
        "off" | "false" => Ok(ExplainMode::Off),
        "on" | "true" => Ok(ExplainMode::On),
        "verbose" => Ok(ExplainMode::Verbose),
        _ => Err(format!("unsupported explain mode `{raw}`")),
    }
}

async fn register_pending_approval(
    state: &Arc<Mutex<AppState>>,
    approval_id: &str,
    turn_id: &str,
    target: oneshot::Sender<ApprovalResponse>,
    outcome: Option<oneshot::Receiver<ApprovalOutcome>>,
) -> Option<ApprovalDelivery> {
    let mut guard = state.lock().await;
    let thread_id = guard
        .active_turn
        .as_ref()
        .filter(|active| active.turn_id == turn_id && !*guard.approvals_closed.lock().unwrap())
        .map(|active| active.thread_id.clone());
    let Some(thread_id) = thread_id else {
        let _ = target.send(ApprovalResponse::Deny);
        return None;
    };
    let (response_tx, response) = oneshot::channel();
    let (delivered, receipt) = oneshot::channel();
    guard.pending_approvals.insert(
        approval_id.to_string(),
        PendingApproval {
            grant_waiter: None,
            thread_id,
            turn_id: turn_id.to_string(),
            response_tx,
            delivered: receipt,
            outcome,
        },
    );
    Some(ApprovalDelivery {
        closed: guard.approvals_closed.clone(),
        target,
        response,
        delivered,
    })
}

async fn deliver_approval(
    delivery: ApprovalDelivery,
    notified: oneshot::Receiver<()>,
    state: Arc<Mutex<AppState>>,
    writer: JsonWriter,
    thread_id: String,
    turn_id: String,
    approval_id: String,
) {
    let ApprovalDelivery {
        closed,
        mut target,
        response,
        delivered,
    } = delivery;
    let response = tokio::select! {
        biased;
        _ = target.closed() => None,
        response = response => match response {
            Ok(response) => Some(response),
            Err(_) => return,
        },
    };
    if let Some(response) = response {
        let (response, notify_closed, lease) = match response {
            PendingApprovalResponse::User(response, lease) => (response, false, lease),
            PendingApprovalResponse::Deny => (ApprovalResponse::Deny, true, None),
        };
        // The prompt has already left the map. Serialize only the final
        // synchronous send with disconnect, never await with a credential lease.
        let accepted = {
            let closed = closed.lock().unwrap();
            if *closed {
                drop(target);
                false
            } else {
                target.send(response).is_ok()
            }
        };
        drop(lease);
        let _ = delivered.send(accepted);
        if accepted && !notify_closed {
            return;
        }
    } else {
        let _ = delivered.send(false);
    }
    state.lock().await.pending_approvals.remove(&approval_id);
    // The write may have reached the pipe even if its acknowledgement timed out.
    // Keep closure behind that attempt; an unmatched closure is harmless.
    let _ = notified.await;
    let _ = write_notification(
        &writer,
        "approval/closed",
        serde_json::json!({
            "threadId": thread_id,
            "turnId": turn_id,
            "approvalId": approval_id,
        }),
    )
    .await;
}

async fn deny_pending_approval(state: &Arc<Mutex<AppState>>, approval_id: &str) {
    let pending = state.lock().await.pending_approvals.remove(approval_id);
    if let Some(pending) = pending
        && pending
            .response_tx
            .send(PendingApprovalResponse::Deny)
            .is_ok()
    {
        let _ = pending.delivered.await;
    }
}

async fn deny_pending_approvals_for_turn(state: &Arc<Mutex<AppState>>, turn_id: &str) {
    let pending = {
        let mut guard = state.lock().await;
        let ids: Vec<String> = guard
            .pending_approvals
            .iter()
            .filter(|(_, pending)| pending.turn_id == turn_id)
            .map(|(id, _)| id.clone())
            .collect();
        ids.into_iter()
            .filter_map(|id| guard.pending_approvals.remove(&id))
            .collect::<Vec<_>>()
    };
    for pending in pending {
        if pending
            .response_tx
            .send(PendingApprovalResponse::Deny)
            .is_ok()
        {
            let _ = pending.delivered.await;
        }
    }
}

struct ApprovalNotification<'a> {
    approval_id: &'a str,
    thread_id: &'a str,
    turn_id: &'a str,
    tool: &'a str,
    header: &'a str,
    detail: Option<&'a str>,
    reason: &'a str,
    args: &'a Value,
}

fn approval_notification_params(notification: ApprovalNotification<'_>) -> Value {
    serde_json::json!({
        "approval": {
            "id": notification.approval_id,
            "threadId": notification.thread_id,
            "turnId": notification.turn_id,
            "tool": notification.tool,
            "header": notification.header,
            "detail": notification.detail,
            "reason": notification.reason,
            "args": notification.args,
        }
    })
}

fn approval_response_from_params(params: &Value) -> Result<ApprovalResponse, String> {
    let decision = params
        .get("decision")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| "approval/respond missing decision".to_string())?;
    match decision {
        "allow_once" => Ok(ApprovalResponse::AllowOnce),
        "deny" => Ok(ApprovalResponse::Deny),
        _ => Err(format!("unsupported approval decision `{decision}`")),
    }
}

async fn warn_unconfirmed_tool_outcomes(writer: &JsonWriter, turn_id: &str) {
    let _ = write_notification(
        writer,
        "warning",
        serde_json::json!({
            "turnId": turn_id,
            "message": "Some tool outcomes are unconfirmed. The original operations may have run.",
        }),
    )
    .await;
}

async fn write_admitted(writer: &JsonWriter, thread_id: &str, turn_id: &str) -> Result<(), String> {
    write_notification(
        writer,
        "turn/admitted",
        serde_json::json!({"threadId":thread_id, "turnId":turn_id}),
    )
    .await
}

async fn write_run_bound(
    writer: &JsonWriter,
    thread_id: &str,
    turn_id: &str,
    run_id: &str,
) -> Result<(), String> {
    write_notification(
        writer,
        "turn/runBound",
        serde_json::json!({"threadId":thread_id, "turnId":turn_id, "runId":run_id}),
    )
    .await
}

async fn project_confirmed_action(
    writer: &JsonWriter,
    thread_id: String,
    terminal: &DurableRunTerminal,
    output: &RecordedRunOutput,
    refresh_thread: bool,
) -> TurnOutcome {
    if let Some(wire) = &writer.1 {
        wire.bind_terminal(&terminal.run_id);
    }
    let delivery = write_turn_output(writer, output.text.as_deref(), output.usage).await;
    if let Err(error) = &delivery {
        tracing::debug!(%error, "confirmed chat action output unavailable");
    }
    TurnOutcome::from_run(thread_id, terminal, refresh_thread || delivery.is_err())
}

async fn write_turn_output(
    writer: &JsonWriter,
    text: Option<&str>,
    usage: Option<(u64, u64)>,
) -> Result<(), String> {
    if let Some(text) = text {
        write_notification(
            writer,
            "item/completed",
            serde_json::json!({"item": {"type": "agentMessage", "text": text}}),
        )
        .await?;
    }
    if let Some((input, output)) = usage {
        write_notification(
            writer,
            "thread/tokenUsage/updated",
            serde_json::json!({"tokenUsage": {"last": {"inputTokens": input, "outputTokens": output}}}),
        )
        .await?;
    }
    Ok(())
}

fn thread_started_params(thread_id: &str, previous_thread_id: Option<&str>) -> Value {
    let mut params = serde_json::json!({
        "thread": {"id": thread_id},
    });
    if let Some(previous_thread_id) = previous_thread_id {
        params["previousThreadId"] = Value::String(previous_thread_id.to_string());
    }
    params
}

fn turn_completed_params(turn_id: &str, thread_id: &str, status: &str) -> Value {
    serde_json::json!({
        "turn": {"id": turn_id},
        "threadId": thread_id,
        "status": status,
    })
}

fn turn_failed_params(turn_id: &str, thread_id: &str, failure: &AppServerFailure) -> Value {
    let mut params = turn_completed_params(turn_id, thread_id, "failed");
    params["committed"] = Value::Bool(failure.committed);
    params["commitUnknown"] = Value::Bool(failure.commit_unknown);
    params["projectionRepairRequired"] = Value::Bool(failure.projection_repair_required);
    params["error"] = serde_json::json!({
        "code": failure.code,
        "message": failure.message,
        "retryable": failure.retryable,
    });
    if let Some(session_id) = failure.canonical_session_id.as_ref() {
        params["sessionId"] = Value::String(session_id.clone());
    }
    params
}

fn tool_completion_params(
    id: &str,
    name: &str,
    status: &str,
    duration_ms: Option<u64>,
    terminal: Option<&Value>,
) -> Value {
    use serde_json::json;
    let (kind, code) = match status {
        "completed" | "succeeded" | "success" => ("succeeded", None),
        "failed" | "error" => ("failed", Some("tool_failed")),
        "denied" | "rejected" => ("rejected", Some("tool_rejected")),
        "cancelled" => ("cancelled", Some("tool_cancelled")),
        _ => ("unknown", None),
    };
    // Only Server-issued integrity metadata may cross this boundary. Raw tool
    // output may contain credentials or data outside the caller's grant.
    let evidence = terminal.and_then(|event| {
        let hash = event["result_sha256"].as_str()?;
        let bytes = event["result_bytes"].as_u64()?;
        (hash.len() == 64 && hash.bytes().all(|c| c.is_ascii_hexdigit()))
            .then(|| json!({"sha256":hash,"bytes":bytes}))
    });
    json!({"item": {
        "type":"dynamicToolCall", "id":id, "name":name, "tool":name,
        "status":status, "durationMs": duration_ms,
        "result":{"kind":kind,"evidence":evidence,"contentOmitted":true},
        "error":code.map(|code|json!({"code":code,"retryable":false}))
    }})
}

async fn write_stream_notification(writer: &JsonWriter, event: StreamEvent) -> Result<(), String> {
    let Some((method, params)) = stream_event_notification(&event) else {
        return Ok(());
    };
    write_notification(writer, method, params).await
}

fn stream_event_notification(event: &StreamEvent) -> Option<(&'static str, Value)> {
    match event {
        StreamEvent::Token {
            model_item_id,
            text: delta,
        } if !delta.is_empty() => Some((
            "item/agentMessage/delta",
            serde_json::json!({"model_item_id": model_item_id, "delta": delta}),
        )),
        StreamEvent::Thinking(true) => Some((
            "item/started",
            serde_json::json!({"item": {"type": "reasoning"}}),
        )),
        StreamEvent::Thinking(false) => Some((
            "item/completed",
            serde_json::json!({"item": {"type": "reasoning"}}),
        )),
        StreamEvent::ThinkingChunk {
            model_item_id,
            text,
        } if !text.is_empty() => Some((
            "item/reasoning/textDelta",
            serde_json::json!({"model_item_id": model_item_id, "delta": text}),
        )),
        StreamEvent::RuntimeFeedback(frame) => Some((
            "turn/runtimeFeedback",
            serde_json::json!({"runtimeFeedback": frame}),
        )),
        StreamEvent::SystemWarning(message) => {
            Some(("warning", serde_json::json!({"message": message})))
        }
        StreamEvent::ToolStarted {
            name,
            description,
            tool_use_id,
            ..
        } => Some((
            "item/started",
            serde_json::json!({
                "item": {
                    "type": "dynamicToolCall",
                    "id": tool_use_id,
                    "tool": name,
                    "name": name,
                    "arguments": {"description": description},
                    "input": {"description": description},
                }
            }),
        )),
        StreamEvent::ToolCompleted {
            run_id: _,
            name,
            status,
            duration_ms,
            tool_use_id,
            server_terminal,
            ..
        } => Some((
            "item/completed",
            tool_completion_params(
                tool_use_id,
                name,
                status,
                Some(*duration_ms),
                server_terminal.as_ref(),
            ),
        )),
        StreamEvent::ArtifactPublication(outcome) => {
            Some(("turn/artifactPublication", outcome.to_wire()))
        }
        StreamEvent::ExplainAnalyze(event) => {
            let mut params = serde_json::to_value(event).ok()?;
            params.as_object_mut()?.insert(
                "type".to_string(),
                Value::String(astra_turn_types::EXPLAIN_ANALYZE_EVENT_TYPE.to_string()),
            );
            Some(("turn/explainAnalyze", params))
        }
        StreamEvent::ExplainAnalyzeRecovery {
            events, complete, ..
        } => Some((
            "turn/explainAnalyzeSnapshot",
            serde_json::json!({
                "events": events,
                "deliveryDegraded": !complete,
            }),
        )),
        StreamEvent::ExplainAnalyzeSnapshot {
            events,
            delivery_degraded,
        } => Some((
            "turn/explainAnalyzeSnapshot",
            serde_json::json!({
                "events": events,
                "deliveryDegraded": delivery_degraded,
            }),
        )),
        StreamEvent::ExplainAnalyzeGap => Some((
            "turn/explainAnalyzeGap",
            serde_json::json!({"recovered": false}),
        )),
        StreamEvent::UserIntentApplied {
            intent_id,
            delivery,
            status,
            event_index,
            content,
        } => Some((
            "turn/userIntentApplied",
            serde_json::json!({
                "intentId": intent_id,
                "delivery": delivery,
                "status": status,
                "eventIndex": event_index,
                "content": content,
            }),
        )),
        StreamEvent::UserIntentReturned {
            intent_id,
            delivery,
            status,
            event_index,
            content,
        } => Some((
            "turn/userIntentReturned",
            serde_json::json!({
                "intentId": intent_id,
                "delivery": delivery,
                "status": status,
                "eventIndex": event_index,
                "content": content,
            }),
        )),
        _ => None,
    }
}

async fn write_response(writer: &JsonWriter, id: Value, result: Value) -> Result<(), String> {
    write_json_line(
        writer,
        serde_json::json!({
            "id": id,
            "result": result,
        }),
    )
    .await
}

async fn write_response_error(writer: &JsonWriter, id: Value, error: &str) -> Result<(), String> {
    write_json_line(
        writer,
        serde_json::json!({
            "id": id,
            "error": {"code":-32602,"message": error,"data":{"code":"invalid_params","retryable":false}},
        }),
    )
    .await
}

async fn write_response_failure(
    writer: &JsonWriter,
    id: Value,
    failure: &AppServerFailure,
) -> Result<(), String> {
    write_json_line(writer, response_failure_value(id, failure)).await
}

fn response_failure_value(id: Value, failure: &AppServerFailure) -> Value {
    let mut value = serde_json::json!({
        "id": id,
        "error": {
            "code": -32000,
            "message": failure.message,
            "data": {
                "code": failure.code,
                "retryable": failure.retryable,
                "committed": failure.committed,
                "commitUnknown": failure.commit_unknown,
                "projectionRepairRequired": failure.projection_repair_required,
            }
        },
    });
    if let Some(session_id) = failure.canonical_session_id.as_ref() {
        value["error"]["data"]["sessionId"] = Value::String(session_id.clone());
    }
    if let Some(run_id) = failure.guidance_run_id.as_deref() {
        value["error"]["data"]["runId"] = Value::String(run_id.to_owned());
    }
    if let Some(intent_id) = failure.guidance_intent_id.as_deref() {
        value["error"]["data"]["intentId"] = Value::String(intent_id.to_owned());
    }
    if failure.guidance_attempt_not_admitted {
        value["error"]["data"]["attemptNotAdmitted"] = Value::Bool(true);
    }
    if let Some(intent_id) = failure.guidance_blocking_intent_id.as_deref() {
        value["error"]["data"]["blockingIntentId"] = Value::String(intent_id.to_owned());
    }
    value
}

fn turn_failure_params(failure: &AppServerFailure, turn_id: &str, thread_id: &str) -> Value {
    let mut params = serde_json::json!({
        "code": failure.code,
        "message": failure.message,
        "retryable": failure.retryable,
        "committed": failure.committed,
        "commitUnknown": failure.commit_unknown,
        "projectionRepairRequired": failure.projection_repair_required,
        "turnId": turn_id,
        "threadId": thread_id,
    });
    if let Some(session_id) = failure.canonical_session_id.as_ref() {
        params["sessionId"] = Value::String(session_id.clone());
    }
    params
}

async fn write_notification(
    writer: &JsonWriter,
    method: &str,
    params: Value,
) -> Result<(), String> {
    write_json_line(
        writer,
        serde_json::json!({
            "method": method,
            "params": params,
        }),
    )
    .await
}

async fn write_json_line(writer: &JsonWriter, value: Value) -> Result<(), String> {
    let line = if let Some(connection) = &writer.1 {
        let Some(line) = connection.project(value)? else {
            return Ok(());
        };
        line
    } else {
        serde_json::to_string(&value).map_err(|e| e.to_string())?
    };
    // One detached thread owns stdout, so an unread pipe neither blocks the
    // async executor nor prevents the runtime from shutting down. Delivery
    // remains uncertain if the deadline expires after a write started.
    let (reply, result) = oneshot::channel();
    tokio::time::timeout(Duration::from_secs(5), async {
        writer
            .0
            .send((line, reply))
            .await
            .map_err(|_| "stdout writer stopped".to_string())?;
        result
            .await
            .map_err(|_| "stdout writer stopped before reporting delivery".to_string())?
    })
    .await
    .map_err(|_| "stdout delivery timed out; the write may still complete".to_string())?
}

#[cfg(test)]
mod tests {
    use super::{
        AppServerFailure, AppState, JsonWriter, SESSION_COMMIT_UNKNOWN_CODE,
        SESSION_PERSISTENCE_FAILED_CODE, SESSION_PROJECTION_FAILED_CODE, ServerContext,
        TURN_CONFLICT_CODE, TurnRequest, approval_response_from_params, begin_turn,
        deliver_approval, deny_pending_approvals_for_turn, execute_turn_task,
        explain_mode_from_params, interrupt_matching_turn, join_or_abort_app_server_task,
        next_thread_id_after_turn, persist_app_server_turn, publish_committed_session_authority,
        register_edge_before_chat, register_pending_approval, requested_thread_id,
        response_failure_value, resume_server_thread, run_app_server_lines, run_turn,
        set_thread_if_idle, start_server_thread, stream_event_notification, thread_started_params,
        try_load_session_continuation_for_recovery, turn_completed_params, turn_failed_params,
        turn_failure_params, with_thread_binding_deadline,
    };
    use crate::ExplainMode;
    use crate::cli::chat_stream::{ApprovalResponse, StreamEvent};
    use crate::cli::cli_config::cli_utils::{CredentialsFile, Profile, save_credentials};
    use crate::cli::command_router::HeadlessCanonicalCommitStatus;
    use crate::cli::permission_manager::PermissionMode;
    use crate::test_utils::ProcessEnvGuard;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio::sync::{Barrier, Mutex, Notify, oneshot};
    use tokio_util::sync::CancellationToken;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[tokio::test]
    async fn app_server_rejects_a_closed_approval_without_false_success() {
        let state = Arc::new(Mutex::new(AppState {
            thread_id: Some("thread".into()),
            ..Default::default()
        }));
        {
            let mut guard = state.lock().await;
            begin_turn(
                &mut guard,
                None,
                "turn",
                Arc::new(CancellationToken::new()),
                None,
            )
            .unwrap();
        }
        let captured = Arc::new(std::sync::Mutex::new(Vec::new()));
        let output = captured.clone();
        let writer = JsonWriter::start(move |line| {
            output.lock().unwrap().push(line.to_string());
            Ok(())
        });
        let (closed_tx, closed_rx) = oneshot::channel();
        drop(closed_rx);
        let (live_tx, live_rx) = oneshot::channel();
        for (id, target) in [("closed", closed_tx), ("live", live_tx)] {
            let delivery = register_pending_approval(&state, id, "turn", target, None)
                .await
                .unwrap();
            let (notification_done, notified) = oneshot::channel();
            notification_done.send(()).unwrap();
            tokio::spawn(deliver_approval(
                delivery,
                notified,
                state.clone(),
                writer.clone(),
                "thread".into(),
                "turn".into(),
                id.into(),
            ));
        }
        let ctx = ServerContext {
            api: astra_thin_client::ThinClient::new("http://127.0.0.1:1", None).unwrap(),
            auth_profile: None,
            owner: None,
            default_model: None,
            system_prompt: None,
            runtime_config: Arc::new(astra_config::RuntimeConfig::default()),
        };
        let lines = ["closed", "live"]
            .into_iter()
            .enumerate()
            .map(|(index, approval_id)| {
                Ok(serde_json::json!({
                    "id": index, "method": "approval/respond",
                    "params": {"approvalId": approval_id, "decision": "allow_once"},
                })
                .to_string())
            });
        run_app_server_lines(
            tokio_stream::iter(lines),
            ctx,
            state.clone(),
            writer,
            Duration::from_secs(1),
        )
        .await
        .unwrap();
        let responses: Vec<serde_json::Value> = captured
            .lock()
            .unwrap()
            .iter()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert!(responses.iter().any(|response| response["id"] == 0
            && response["error"]["data"]["code"] == "approval_closed"));
        assert!(
            responses
                .iter()
                .any(|response| response["id"] == 1 && response["result"]["ok"] == true)
        );
        assert_eq!(live_rx.await.unwrap(), ApprovalResponse::AllowOnce);
        assert!(state.lock().await.pending_approvals.is_empty());
    }

    #[tokio::test]
    async fn disconnect_withdraws_an_approval_already_queued_for_delivery() {
        for failure in [false, true] {
            let state = Arc::new(Mutex::new(AppState {
                thread_id: Some("thread".into()),
                ..Default::default()
            }));
            begin_turn(
                &mut *state.lock().await,
                None,
                "turn",
                Arc::new(CancellationToken::new()),
                None,
            )
            .unwrap();
            let (target, decision) = oneshot::channel();
            let relay = register_pending_approval(&state, "prompt", "turn", target, None)
                .await
                .unwrap();
            // The RPC has queued the grant and removed the prompt. Hold the
            // relay until the real input loop observes EOF or a read error.
            let pending = state
                .lock()
                .await
                .pending_approvals
                .remove("prompt")
                .unwrap();
            pending
                .response_tx
                .send(super::PendingApprovalResponse::User(
                    ApprovalResponse::AllowOnce,
                    None,
                ))
                .unwrap();
            let ctx = ServerContext {
                api: astra_thin_client::ThinClient::new("http://127.0.0.1:1", None).unwrap(),
                auth_profile: None,
                owner: None,
                default_model: None,
                system_prompt: None,
                runtime_config: Arc::new(astra_config::RuntimeConfig::default()),
            };
            let writer = JsonWriter::start(|_| Ok(()));
            let input = failure.then(|| Err(std::io::Error::other("lost input")));
            let result = run_app_server_lines(
                tokio_stream::iter(input),
                ctx,
                state.clone(),
                writer.clone(),
                Duration::from_secs(1),
            )
            .await;
            assert_eq!(result.is_err(), failure);
            let (sent, notified) = oneshot::channel();
            sent.send(()).unwrap();
            deliver_approval(
                relay,
                notified,
                state,
                writer,
                "thread".into(),
                "turn".into(),
                "prompt".into(),
            )
            .await;
            assert!(!pending.delivered.await.unwrap());
            assert!(!matches!(decision.await, Ok(ApprovalResponse::AllowOnce)));
        }
    }

    #[tokio::test]
    async fn automatic_denial_closes_the_prompt_without_authorizing_it() {
        let state = Arc::new(Mutex::new(AppState {
            thread_id: Some("thread".into()),
            ..Default::default()
        }));
        {
            let mut guard = state.lock().await;
            begin_turn(
                &mut guard,
                Some("thread".into()),
                "turn",
                Arc::new(CancellationToken::new()),
                None,
            )
            .unwrap();
        }
        let (target, response) = oneshot::channel();
        let delivery = register_pending_approval(&state, "approval", "turn", target, None)
            .await
            .unwrap();
        let (notification_done, notified) = oneshot::channel();
        let (events, mut received) = tokio::sync::mpsc::unbounded_channel();
        let writer = JsonWriter::start(move |line| {
            let _ = events.send(line.to_owned());
            Ok(())
        });
        tokio::spawn(deliver_approval(
            delivery,
            notified,
            state.clone(),
            writer,
            "thread".into(),
            "turn".into(),
            "approval".into(),
        ));
        deny_pending_approvals_for_turn(&state, "turn").await;
        assert_eq!(response.await.unwrap(), ApprovalResponse::Deny);
        assert!(matches!(
            received.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));
        // A timed-out or canceled write may still have reached the client.
        drop(notification_done);
        let event: serde_json::Value = serde_json::from_str(
            &tokio::time::timeout(Duration::from_secs(1), received.recv())
                .await
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(event["method"], "approval/closed");
        assert_eq!(event["params"]["approvalId"], "approval");
    }

    #[tokio::test]
    async fn confirmed_completion_requests_refresh_after_one_failed_output_write() {
        use astra_turn_core::chat_turn_sse_dispatch::{
            RecordedRunOutput, durable_run_terminal_from_event,
        };
        use serde_json::{Value, json};

        let terminal = durable_run_terminal_from_event(&json!({
            "type": "run_finished", "run_id": "run-1", "status": "completed", "owner_generation": 1,
        }))
        .unwrap()
        .unwrap();
        let output = RecordedRunOutput {
            text: Some("Saved answer".into()),
            usage: Some((23, 7)),
        };
        for failed_method in [
            None,
            Some("item/completed"),
            Some("thread/tokenUsage/updated"),
        ] {
            let mut fail_once = failed_method;
            let notifications = Arc::new(std::sync::Mutex::new(Vec::new()));
            let captured = notifications.clone();
            let writer = JsonWriter::start(move |line| {
                let event: Value = serde_json::from_str(line).unwrap();
                if fail_once.is_some_and(|method| event["method"] == method) {
                    fail_once = None;
                    return Err("fixture output unavailable for one write".to_owned());
                }
                captured.lock().unwrap().push(event);
                Ok(())
            });
            let outcome = super::project_confirmed_action(
                &writer,
                "session-1".into(),
                &terminal,
                &output,
                false,
            )
            .await;
            let state = Mutex::new(AppState::default());
            super::finish_turn_task(&state, &writer, "session-1", "action-1", Ok(outcome)).await;
            let received = notifications.lock().unwrap();
            let completed = received.last().unwrap();
            assert_eq!(completed["method"], "turn/completed");
            assert_eq!(completed["params"]["status"], "completed");
            assert!(completed["params"].get("error").is_none());
            assert_eq!(completed["params"]["turn"]["id"], "action-1");
            assert_eq!(
                completed["params"]["refreshThread"].as_bool(),
                failed_method.map(|_| true)
            );
            match failed_method {
                None => {
                    assert_eq!(received.len(), 3);
                    assert_eq!(received[0]["params"]["item"]["text"], "Saved answer");
                    assert_eq!(
                        received[1]["params"]["tokenUsage"]["last"]["outputTokens"],
                        7
                    );
                }
                Some("item/completed") => assert_eq!(received.len(), 1),
                Some(_) => {
                    assert_eq!(received.len(), 2);
                    assert_eq!(received[0]["params"]["item"]["text"], "Saved answer");
                }
            }
        }
    }

    #[tokio::test]
    async fn blocked_output_does_not_block_the_async_executor() {
        let (started_tx, started_rx) = oneshot::channel();
        let mut started_tx = Some(started_tx);
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let writer = JsonWriter::start(move |_| {
            let _ = started_tx.take().unwrap().send(());
            release_rx.recv().unwrap();
            Ok(())
        });
        let mut task = tokio::spawn(async move {
            super::write_json_line(&writer, serde_json::json!({"id":1})).await
        });
        tokio::select! {
            started = started_rx => started.unwrap(),
            result = &mut task => panic!("write ended before the output thread started: {result:?}"),
        }
        // The output owner is a real thread; only pause once it has started.
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(5)).await;
        let error = task
            .await
            .unwrap()
            .expect_err("unread output must time out");
        assert!(error.contains("may still complete"));
        release_tx.send(()).unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn lost_terminal_closes_the_attached_pipe_even_with_idle_stdin() {
        use serde_json::json;

        let (started, blocked) = oneshot::channel();
        let mut started = Some(started);
        let (release, wait) = std::sync::mpsc::channel();
        let mut writer = JsonWriter::start(move |_| {
            started.take().unwrap().send(()).unwrap();
            wait.recv().unwrap();
            Ok(())
        });
        let caller = serde_json::from_value(json!({
            "apiUrl":"http://127.0.0.1:1", "login":"test", "accountId":"owner",
            "revision":"test", "offeringId":"test", "timeoutSeconds":60, "hardTurnLimit":8
        }))
        .unwrap();
        let connection = Arc::new(super::wire::Connection::new(caller, Ok(())));
        connection.attach(&json!("1"), "thread", "turn", None);
        writer.1 = Some(connection.clone());
        let (reply, result) = oneshot::channel();
        writer.0.send(("blocked".into(), reply)).await.unwrap();
        blocked.await.unwrap();
        let state = Arc::new(Mutex::new(AppState::default()));
        let ctx = ServerContext {
            api: astra_thin_client::ThinClient::new(&connection.caller.api_url, None).unwrap(),
            auth_profile: None,
            owner: None,
            default_model: None,
            system_prompt: None,
            runtime_config: Arc::new(astra_config::RuntimeConfig::default()),
        };
        let server = run_app_server_lines(
            tokio_stream::pending(),
            ctx,
            state.clone(),
            writer.clone(),
            Duration::from_secs(1),
        );
        let finish = super::finish_turn_task(
            &state,
            &writer,
            "thread",
            "turn",
            Ok(super::TurnOutcome::Deferred("observation_unavailable")),
        );
        let (closed, ()) = tokio::time::timeout(Duration::from_secs(6), async {
            tokio::join!(server, finish)
        })
        .await
        .expect("a lost terminal must not wait for another request");
        assert!(closed.unwrap_err().contains("terminal delivery"));
        assert!(connection.active().is_none());
        release.send(()).unwrap();
        result.await.unwrap().unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn expired_queued_output_is_not_delivered_later() {
        let (started_tx, started_rx) = oneshot::channel();
        let mut started_tx = Some(started_tx);
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let written = Arc::new(std::sync::Mutex::new(Vec::new()));
        let output = written.clone();
        let writer = JsonWriter::start(move |line| {
            if let Some(started) = started_tx.take() {
                let _ = started.send(());
                release_rx.recv().unwrap();
            }
            output.lock().unwrap().push(line.to_owned());
            Ok(())
        });
        let (first_reply, first_result) = oneshot::channel();
        writer
            .0
            .send(("{\"id\":1}".into(), first_reply))
            .await
            .unwrap();
        started_rx.await.unwrap();
        let second_writer = writer.clone();
        let second = tokio::spawn(async move {
            super::write_json_line(&second_writer, serde_json::json!({"id":2})).await
        });
        while writer.0.capacity() != 0 {
            assert!(!second.is_finished(), "second write stopped before enqueue");
            tokio::task::yield_now().await;
        }
        tokio::time::advance(Duration::from_secs(5)).await;
        let error = second
            .await
            .unwrap()
            .expect_err("queued output must time out");
        assert!(error.contains("may still complete"));
        release_tx.send(()).unwrap();
        first_result.await.unwrap().unwrap();
        // The output owner is a real OS thread; let it run without Tokio's
        // paused-clock auto-advance racing the next write's deadline.
        tokio::time::resume();
        super::write_json_line(&writer, serde_json::json!({"id":3}))
            .await
            .unwrap();
        assert_eq!(*written.lock().unwrap(), ["{\"id\":1}", "{\"id\":3}"]);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn privacy_app_server_rejects_before_any_server_request() {
        let _env = ProcessEnvGuard::remove("ASTRA_JOURNAL_CONTENT_REDACT");
        unsafe { crate::test_utils::set_var_serial("ASTRA_JOURNAL_CONTENT_REDACT", "1") };
        let server = MockServer::start().await;
        let error = super::run_stdio_app_server("test", None).await.unwrap_err();
        assert!(error.contains("requires durable local continuation"));
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    fn runtime_feedback_frame() -> astra_turn_core::context_feedback::RuntimeFeedbackFrame {
        serde_json::from_value(serde_json::json!({
            "schema_version": 4,
            "identity": {
                "session_id": "session-desktop",
                "run_id": "run-desktop",
                "agent_id": "orchestrator",
                "model_id": "deepseek-v4-flash",
                "topology": "cli_server"
            },
            "progress": {
                "session_turn": 1,
                "agentic_round_index": 1,
                "llm_rounds_completed": 2,
                "slice_round_limit": 60,
                "slice_rounds_remaining": 58
            },
            "context": {"compaction_tier": "normal"},
            "was_truncated": false,
            "policy_feedback": {"state": "not_evaluated"}
        }))
        .unwrap()
    }

    #[test]
    fn app_server_projects_runtime_feedback_for_desktop_clients() {
        let frame = runtime_feedback_frame();
        let (method, params) =
            stream_event_notification(&StreamEvent::RuntimeFeedback(Box::new(frame.clone())))
                .expect("runtime feedback notification");
        assert_eq!(method, "turn/runtimeFeedback");
        assert_eq!(params["runtimeFeedback"], serde_json::json!(frame));
    }

    #[test]
    fn app_server_forwards_system_warnings() {
        let message = "A previous tool result is unknown; inspect the state before retrying.";
        let (method, params) =
            stream_event_notification(&StreamEvent::SystemWarning(message.into()))
                .expect("warning notification");
        assert_eq!(method, "warning");
        assert_eq!(params["message"], message);
    }

    #[test]
    #[serial_test::serial]
    fn app_server_settlement_restores_deferred_activation_for_the_next_turn() {
        let (_sessions, _sessions_guard) = crate::tests::isolated_sessions_dir();
        let _credentials_guard = crate::tests::isolate_credentials();
        let session_id = format!("app-server-activation-{}", uuid::Uuid::new_v4());
        let lease =
            astra_services::session_journal::SessionExecutionLease::try_acquire(&session_id)
                .unwrap();
        let mut result = crate::tests::stub_stream_result("done");
        result.session_id = Some(session_id.clone());
        result.tools_used = vec!["github".to_string()];
        result.final_messages = vec![
            serde_json::json!({"role": "user", "content": "list pull requests"}),
            serde_json::json!({"role": "assistant", "content": "done"}),
        ];

        let rebound_thread_id = persist_app_server_turn(
            None,
            Some("test-model"),
            "client-thread",
            "list pull requests",
            &mut result,
            std::time::Instant::now(),
            Some(&lease),
        )
        .expect("fully durable settlement");
        assert_eq!(rebound_thread_id, session_id);

        let csl = crate::cli::session::session_continuation::load_csl_continuation(&session_id)
            .expect("exact CSL projection must parse")
            .expect("exact CSL projection must exist");
        assert!(csl.deferred_tool_activations.is_empty());

        let continuation = try_load_session_continuation_for_recovery(&session_id)
            .expect("next app-server turn must be readable")
            .expect("next app-server turn continuation");
        assert!(continuation.deferred_tool_activations.is_empty());
        assert_eq!(
            continuation
                .messages
                .get(..result.final_messages.len())
                .expect("persisted user-visible messages"),
            result.final_messages.as_slice(),
            "runtime-owned projections may follow, but must not replace or reorder the turn"
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn app_server_rejects_damaged_continuation_before_admitting_a_turn() {
        use std::io::Write;

        let (_sessions, _sessions_guard) = crate::tests::isolated_sessions_dir();
        let _credentials_guard = crate::tests::isolate_credentials();
        let _token_guard = ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        let _registry_guard = ProcessEnvGuard::remove("ASTRA_EDGE_REGISTRY");
        unsafe { crate::test_utils::set_var_serial("ASTRA_EDGE_REGISTRY", "0") };
        let mut credentials = CredentialsFile::default();
        credentials.profiles.insert(
            "default".into(),
            Profile {
                account_id: Some("test-account".into()),
                access_token: Some("test-token".into()),
                ..Default::default()
            },
        );
        save_credentials(&credentials).unwrap();
        let session_id = format!("app-server-torn-{}", uuid::Uuid::new_v4());
        crate::cli::session::session_recovery::csl::write_full_csl_snapshot_atomic(
            &session_id,
            1,
            &[serde_json::json!({"role":"user", "content":"older"})],
            &Default::default(),
        )
        .unwrap();
        let path = crate::cli::session::session_recovery::io::csl_log_path_for(&session_id);
        std::fs::OpenOptions::new()
            .append(true)
            .open(path)
            .unwrap()
            .write_all(b"{\"content\":\"\xe4\xb8")
            .unwrap();

        let error = run_turn(
            ServerContext {
                api: astra_thin_client::ThinClient::new("http://127.0.0.1:9", None).unwrap(),
                auth_profile: None,
                owner: None,
                default_model: None,
                system_prompt: None,
                runtime_config: Arc::new(astra_config::RuntimeConfig::default()),
            },
            JsonWriter::start(|_| Ok(())),
            TurnRequest {
                accepted: None,
                state: Arc::new(Mutex::new(AppState::default())),
                thread_id: session_id.clone(),
                turn_id: "turn".into(),
                message: "continue".into(),
                params: serde_json::json!({}),
                developer_instructions: None,
                permission_mode: PermissionMode::Auto,
                action_id: None,
                cancel: Arc::new(CancellationToken::new()),
            },
        )
        .await
        .unwrap_err();
        assert!(
            error
                .message
                .contains("local conversation history is unreadable"),
            "{error:?}"
        );
        assert!(!error.committed);
        assert!(
            astra_services::session_journal::SessionExecutionLease::try_acquire(&session_id)
                .is_ok(),
            "a rejected turn must release the session lease"
        );
    }

    #[test]
    fn requested_thread_id_rejects_removed_session_id_even_when_equal() {
        let params = serde_json::json!({
            "threadId": "thread-from-gateway",
            "sessionId": "thread-from-gateway"
        });
        assert!(requested_thread_id(&params).is_err());
    }

    #[test]
    fn requested_thread_id_rejects_conflicting_removed_session_id() {
        let params = serde_json::json!({
            "threadId": "thread-from-gateway",
            "sessionId": "stale-session"
        });
        assert!(requested_thread_id(&params).is_err());
    }

    #[test]
    fn requested_thread_id_rejects_session_id_fallback() {
        let params = serde_json::json!({"sessionId": "session-from-client"});
        assert!(requested_thread_id(&params).is_err());
    }

    #[test]
    fn next_thread_id_after_turn_prefers_server_session_id() {
        assert_eq!(
            next_thread_id_after_turn("temp-thread", Some("sess-123")),
            "sess-123"
        );
        assert_eq!(
            next_thread_id_after_turn("temp-thread", Some("")),
            "temp-thread"
        );
        assert_eq!(
            next_thread_id_after_turn("temp-thread", None),
            "temp-thread"
        );
    }

    #[test]
    fn thread_started_params_include_previous_thread_id_for_rebinds() {
        let params = thread_started_params("sess-123", Some("temp-thread"));
        assert_eq!(params["thread"]["id"], "sess-123");
        assert_eq!(params["previousThreadId"], "temp-thread");
    }

    #[test]
    fn turn_completed_params_report_canonical_thread_id() {
        let params = turn_completed_params("turn-1", "sess-123", "completed");
        assert_eq!(params["turn"]["id"], "turn-1");
        assert_eq!(params["threadId"], "sess-123");
        assert_eq!(params["status"], "completed");
    }

    #[tokio::test]
    async fn thread_start_binds_a_real_server_session_before_turn_admission() {
        let server = MockServer::start().await;
        let session_id = uuid::Uuid::new_v4().to_string();
        Mock::given(method("POST"))
            .and(path("/sessions"))
            .respond_with(ResponseTemplate::new(201).set_body_json(serde_json::json!({
                "session_id": session_id,
            })))
            .expect(1)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let state = Arc::new(Mutex::new(AppState::default()));

        let bound = start_server_thread(
            &api,
            "test-token",
            &state,
            Some("gateway instructions".to_string()),
        )
        .await
        .unwrap();
        assert_eq!(bound, session_id);
        let guard = state.lock().await;
        assert_eq!(guard.thread_id.as_deref(), Some(session_id.as_str()));
        assert_eq!(
            guard.developer_instructions.as_deref(),
            Some("gateway instructions")
        );
        server.verify().await;
    }

    #[tokio::test]
    async fn failed_thread_creation_preserves_the_current_thread() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/sessions"))
            .respond_with(ResponseTemplate::new(503))
            .expect(1)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let state = Arc::new(Mutex::new(AppState {
            thread_id: Some("existing-session".to_string()),
            ..Default::default()
        }));
        assert!(
            start_server_thread(&api, "test-token", &state, None)
                .await
                .is_err()
        );
        assert_eq!(
            state.lock().await.thread_id.as_deref(),
            Some("existing-session")
        );
        server.verify().await;
    }

    #[tokio::test]
    async fn stalled_thread_start_preserves_binding_and_allows_next_request() {
        let server = MockServer::start().await;
        let session_id = uuid::Uuid::new_v4().to_string();
        let attempts = Arc::new(AtomicUsize::new(0));
        let response_attempts = attempts.clone();
        let response_session_id = session_id.clone();
        Mock::given(method("POST"))
            .and(path("/sessions"))
            .respond_with(move |_: &wiremock::Request| {
                let response = ResponseTemplate::new(201).set_body_json(serde_json::json!({
                    "session_id": response_session_id,
                }));
                if response_attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                    response.set_delay(Duration::from_secs(10))
                } else {
                    response
                }
            })
            .expect(2)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let state = Arc::new(Mutex::new(AppState {
            thread_id: Some("existing-session".to_string()),
            developer_instructions: Some("existing instructions".to_string()),
            ..Default::default()
        }));

        let failure = with_thread_binding_deadline(
            "thread/start",
            Duration::from_secs(1),
            start_server_thread(&api, "test-token", &state, None),
        )
        .await
        .expect_err("stalled session creation must time out");
        assert!(failure.message.contains("thread/start timed out"));
        assert_eq!(
            state.lock().await.thread_id.as_deref(),
            Some("existing-session")
        );
        assert_eq!(
            state.lock().await.developer_instructions.as_deref(),
            Some("existing instructions")
        );

        let bound = with_thread_binding_deadline(
            "thread/start",
            Duration::from_secs(2),
            start_server_thread(&api, "test-token", &state, None),
        )
        .await
        .expect("the next request must be processed after the timeout");
        assert_eq!(bound, session_id);
        assert_eq!(
            state.lock().await.thread_id.as_deref(),
            Some(session_id.as_str())
        );
        server.verify().await;
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn stalled_thread_resume_preflight_allows_next_request() {
        let _credentials_guard = crate::tests::isolate_credentials();
        let mut creds = CredentialsFile::default();
        creds.profiles.insert(
            "default".to_string(),
            Profile {
                access_token: Some("test-token".to_string()),
                ..Default::default()
            },
        );
        save_credentials(&creds).unwrap();

        let server = MockServer::start().await;
        let resume_id = uuid::Uuid::new_v4().to_string();
        let next_id = uuid::Uuid::new_v4().to_string();
        Mock::given(method("GET"))
            .and(path(format!("/sessions/{resume_id}")))
            .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(10)))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/sessions"))
            .respond_with(ResponseTemplate::new(201).set_body_json(serde_json::json!({
                "session_id": next_id,
            })))
            .expect(1)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let state = Arc::new(Mutex::new(AppState {
            thread_id: Some("existing-session".to_string()),
            ..Default::default()
        }));

        let failure = with_thread_binding_deadline(
            "thread/resume",
            Duration::from_secs(1),
            resume_server_thread(&api, Some("default"), &state, resume_id, None, None),
        )
        .await
        .expect_err("stalled resume preflight must time out");
        assert!(failure.message.contains("thread/resume timed out"));
        assert_eq!(
            state.lock().await.thread_id.as_deref(),
            Some("existing-session")
        );

        let bound = with_thread_binding_deadline(
            "thread/start",
            Duration::from_secs(2),
            start_server_thread(&api, "test-token", &state, None),
        )
        .await
        .expect("the next request must be processed after the timeout");
        assert_eq!(bound, next_id);
        server.verify().await;
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn stalled_thread_resume_restore_allows_next_request() {
        let _credentials_guard = crate::tests::isolate_credentials();
        let mut creds = CredentialsFile::default();
        creds.profiles.insert(
            "default".to_string(),
            Profile {
                access_token: Some("test-token".to_string()),
                ..Default::default()
            },
        );
        save_credentials(&creds).unwrap();

        let server = MockServer::start().await;
        let resume_id = uuid::Uuid::new_v4().to_string();
        let next_id = uuid::Uuid::new_v4().to_string();
        Mock::given(method("GET"))
            .and(path(format!("/sessions/{resume_id}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "session_id": resume_id,
                "turn_count": 1,
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path(format!("/sessions/{resume_id}/resume")))
            .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(10)))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/sessions"))
            .respond_with(ResponseTemplate::new(201).set_body_json(serde_json::json!({
                "session_id": next_id,
            })))
            .expect(1)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let state = Arc::new(Mutex::new(AppState {
            thread_id: Some("existing-session".to_string()),
            ..Default::default()
        }));

        let failure = with_thread_binding_deadline(
            "thread/resume",
            Duration::from_secs(1),
            resume_server_thread(&api, Some("default"), &state, resume_id, None, None),
        )
        .await
        .expect_err("stalled restore must time out");
        assert!(failure.message.contains("thread/resume timed out"));
        assert_eq!(
            state.lock().await.thread_id.as_deref(),
            Some("existing-session")
        );

        let bound = with_thread_binding_deadline(
            "thread/start",
            Duration::from_secs(2),
            start_server_thread(&api, "test-token", &state, None),
        )
        .await
        .expect("the next request must be processed after the timeout");
        assert_eq!(bound, next_id);
        server.verify().await;
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn stdio_reader_dispatches_next_start_after_stalled_start() {
        let _credentials_guard = crate::tests::isolate_credentials();
        let mut creds = CredentialsFile::default();
        creds.profiles.insert(
            "default".to_string(),
            Profile {
                account_id: Some("test-account".to_string()),
                access_token: Some("test-token".to_string()),
                ..Default::default()
            },
        );
        save_credentials(&creds).unwrap();

        let server = MockServer::start().await;
        let session_id = uuid::Uuid::new_v4().to_string();
        let attempts = Arc::new(AtomicUsize::new(0));
        let response_attempts = attempts.clone();
        let response_session_id = session_id.clone();
        Mock::given(method("POST"))
            .and(path("/sessions"))
            .respond_with(move |_: &wiremock::Request| {
                let response = ResponseTemplate::new(201).set_body_json(serde_json::json!({
                    "session_id": response_session_id,
                }));
                if response_attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                    response.set_delay(Duration::from_secs(10))
                } else {
                    response
                }
            })
            .expect(2)
            .mount(&server)
            .await;
        let state = Arc::new(Mutex::new(AppState::default()));
        let ctx = ServerContext {
            api: astra_thin_client::ThinClient::new(&server.uri(), None).unwrap(),
            auth_profile: Some("default".to_string()),
            owner: None,
            default_model: None,
            system_prompt: None,
            runtime_config: Arc::new(astra_config::RuntimeConfig::default()),
        };
        let lines = (1..=2).map(|id| {
            Ok(serde_json::json!({"id": id, "method": "thread/start", "params": {}}).to_string())
        });

        run_app_server_lines(
            tokio_stream::iter(lines),
            ctx,
            state.clone(),
            JsonWriter::default(),
            Duration::from_secs(1),
        )
        .await
        .expect("the stdio reader must settle the timeout and dispatch the next line");
        assert_eq!(
            state.lock().await.thread_id.as_deref(),
            Some(session_id.as_str())
        );
        server.verify().await;
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn stdio_reader_dispatches_next_start_after_stalled_resume() {
        let _credentials_guard = crate::tests::isolate_credentials();
        let mut creds = CredentialsFile::default();
        creds.profiles.insert(
            "default".to_string(),
            Profile {
                account_id: Some("test-account".to_string()),
                access_token: Some("test-token".to_string()),
                ..Default::default()
            },
        );
        save_credentials(&creds).unwrap();

        let server = MockServer::start().await;
        let resume_id = uuid::Uuid::new_v4().to_string();
        let next_id = uuid::Uuid::new_v4().to_string();
        Mock::given(method("GET"))
            .and(path(format!("/sessions/{resume_id}")))
            .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(10)))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/sessions"))
            .respond_with(ResponseTemplate::new(201).set_body_json(serde_json::json!({
                "session_id": next_id,
            })))
            .expect(1)
            .mount(&server)
            .await;
        let state = Arc::new(Mutex::new(AppState {
            thread_id: Some("existing-session".to_string()),
            ..Default::default()
        }));
        let ctx = ServerContext {
            api: astra_thin_client::ThinClient::new(&server.uri(), None).unwrap(),
            auth_profile: Some("default".to_string()),
            owner: None,
            default_model: None,
            system_prompt: None,
            runtime_config: Arc::new(astra_config::RuntimeConfig::default()),
        };
        let lines = vec![
            Ok(serde_json::json!({
                "id": 1,
                "method": "thread/resume",
                "params": {"threadId": resume_id},
            })
            .to_string()),
            Ok(serde_json::json!({"id": 2, "method": "thread/start", "params": {}}).to_string()),
        ];

        run_app_server_lines(
            tokio_stream::iter(lines),
            ctx,
            state.clone(),
            JsonWriter::default(),
            Duration::from_secs(1),
        )
        .await
        .expect("the stdio reader must settle the timeout and dispatch the next line");
        assert_eq!(
            state.lock().await.thread_id.as_deref(),
            Some(next_id.as_str())
        );
        server.verify().await;
    }

    #[serial_test::serial]
    #[tokio::test]
    async fn missing_server_resume_does_not_publish_a_stale_thread() {
        let _credentials_guard = crate::tests::isolate_credentials();
        let mut creds = CredentialsFile::default();
        creds.profiles.insert(
            "default".to_string(),
            Profile {
                access_token: Some("test-token".to_string()),
                ..Default::default()
            },
        );
        save_credentials(&creds).unwrap();
        let server = MockServer::start().await;
        let missing_id = uuid::Uuid::new_v4().to_string();
        Mock::given(method("GET"))
            .and(path(format!("/sessions/{missing_id}")))
            .respond_with(ResponseTemplate::new(404))
            .expect(1)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let state = Arc::new(Mutex::new(AppState {
            thread_id: Some("existing-session".to_string()),
            ..Default::default()
        }));

        assert!(
            resume_server_thread(&api, Some("default"), &state, missing_id, None, None)
                .await
                .is_err()
        );
        assert_eq!(
            state.lock().await.thread_id.as_deref(),
            Some("existing-session")
        );
        server.verify().await;
    }

    #[test]
    fn interrupt_only_cancels_the_exact_active_thread_and_turn() {
        let mut state = AppState {
            thread_id: Some("session-1".to_string()),
            ..Default::default()
        };
        let cancel = Arc::new(CancellationToken::new());
        begin_turn(
            &mut state,
            Some("session-1".to_string()),
            "turn-1",
            cancel.clone(),
            None,
        )
        .unwrap();
        for params in [
            serde_json::json!({"threadId": "other", "turnId": "turn-1"}),
            serde_json::json!({"threadId": "session-1", "turnId": "old-turn"}),
            serde_json::json!({"threadId": "session-1"}),
        ] {
            assert!(interrupt_matching_turn(&state, &params).is_err());
            assert!(!cancel.is_cancelled());
        }
        let matched = interrupt_matching_turn(
            &state,
            &serde_json::json!({"threadId": "session-1", "turnId": "turn-1"}),
        )
        .unwrap();
        assert_eq!(matched.as_deref(), Some("turn-1"));
        assert!(cancel.is_cancelled());
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn native_stdio_initializes_with_broken_legacy_metadata() {
        let _home = crate::test_utils::HomeGuard::temp();
        let _credentials = crate::tests::isolate_credentials();
        let _env_token = ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        let root = tempfile::tempdir().unwrap();
        let store =
            astra_credentials::native::NativeStore::with_directory(root.path().join("native"));
        let server = MockServer::start().await;
        let mut session = crate::cli::native_auth::test_session();
        let issuer = format!("{}/realms/moi", server.uri());
        session.environment.issuer = issuer.clone();
        session.environment.astra_url = server.uri();
        session.environment.moi_url = format!("{}/newmoi", server.uri());
        session.environment.authorization_endpoint =
            format!("{issuer}/protocol/openid-connect/auth");
        session.environment.token_endpoint = format!("{issuer}/protocol/openid-connect/token");
        session.environment.revocation_endpoint =
            format!("{issuer}/protocol/openid-connect/revoke");
        session.environment.jwks_uri = format!("{issuer}/protocol/openid-connect/certs");
        let (session, _) = store.publish(session).unwrap();
        let binding = crate::cli::native_auth::binding_for_test(store, session.clone());
        let _active = crate::cli::native_auth::install_active_for_test(binding.clone());
        let login = binding.profile_name();
        let _identity = crate::cli::cli_config::cli_utils::install_cli_profile_identity_for_test(
            &login,
            Some(&session.astra_user_id),
        )
        .unwrap();
        // This is synthetic, damaged local metadata, not a credential value.
        std::fs::write(
            crate::cli::cli_config::cli_utils::credentials_path(),
            b"{invalid-json",
        )
        .unwrap();
        let ctx = ServerContext {
            api: astra_thin_client::ThinClient::new(&server.uri(), None).unwrap(),
            auth_profile: Some(login.clone()),
            owner: None,
            default_model: None,
            system_prompt: None,
            runtime_config: Arc::new(astra_config::RuntimeConfig::default()),
        };
        let caller = super::wire::Caller {
            api_url: server.uri(),
            login,
            account_id: session.astra_user_id,
            revision: "fixture".into(),
            offering_id: "fixture".into(),
            timeout_seconds: 60,
            hard_turn_limit: 8,
            workspace: None,
            tools: vec![],
            approvals: false,
            guide: false,
            interrupt: false,
            read_only: true,
            images: false,
            artifact_refs: false,
            name: "fixture".into(),
            bound: Some("fixture-session".into()),
        };
        let output = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let captured = output.clone();
        let mut writer = JsonWriter::start(move |line| {
            captured.lock().unwrap().push(line.to_owned());
            Ok(())
        });
        writer.1 = Some(Arc::new(super::wire::Connection::new(caller, Ok(()))));
        let lines = vec![Ok(serde_json::json!({
            "jsonrpc":"2.0", "id":"1", "method":"initialize",
            "params":{"protocolVersion":"1"}
        })
        .to_string())];
        run_app_server_lines(
            tokio_stream::iter(lines),
            ctx,
            Arc::new(Mutex::new(AppState::default())),
            writer,
            Duration::from_secs(1),
        )
        .await
        .unwrap();
        let output = output.lock().unwrap();
        let response: serde_json::Value = serde_json::from_str(&output[0]).unwrap();
        assert_eq!(response["result"]["protocolVersion"], "1");
        assert_eq!(
            response["result"]["capabilities"]["methods"],
            serde_json::json!(["turn/observe"])
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn stdio_registration_keeps_native_owner_across_refresh_and_rejects_replacement() {
        use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
        use rsa::{pkcs1::EncodeRsaPrivateKey, traits::PublicKeyParts};
        use wiremock::matchers::header;
        let _home = crate::test_utils::HomeGuard::temp();
        let _credentials = crate::tests::isolate_credentials();
        let _registry = ProcessEnvGuard::remove("ASTRA_EDGE_REGISTRY");
        let _env_token = ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        // A generated, test-only key signs the loopback refresh response. No
        // operator credentials or external provider are involved.
        let key = rsa::RsaPrivateKey::new(&mut rsa::rand_core::OsRng, 2048).unwrap();
        let der = key.to_pkcs1_der().unwrap();
        let encoding = jsonwebtoken::EncodingKey::from_rsa_der(der.as_bytes());
        for transition in [
            "rotation",
            "replacement",
            "refresh_failure",
            "approval",
            "approval_stop",
            "approval_closed",
        ] {
            let approval = matches!(transition, "approval" | "approval_stop" | "approval_closed");
            let root = tempfile::tempdir().unwrap();
            let store =
                astra_credentials::native::NativeStore::with_directory(root.path().join("native"));
            let server = MockServer::start().await;
            let issuer = format!("{}/realms/moi", server.uri());
            let mut session = crate::cli::native_auth::test_session();
            session.environment.issuer = issuer.clone();
            session.environment.astra_url = server.uri();
            session.environment.moi_url = format!("{}/newmoi", server.uri());
            session.environment.authorization_endpoint =
                format!("{issuer}/protocol/openid-connect/auth");
            session.environment.token_endpoint = format!("{issuer}/protocol/openid-connect/token");
            session.environment.revocation_endpoint =
                format!("{issuer}/protocol/openid-connect/revoke");
            session.environment.jwks_uri = format!("{issuer}/protocol/openid-connect/certs");
            session.expires_at = if approval {
                1
            } else {
                astra_credentials::native::unix_now().unwrap() + 10
            };
            let (session, _) = store.publish(session).unwrap();
            let binding = crate::cli::native_auth::binding_for_test(store.clone(), session.clone());
            let _active = crate::cli::native_auth::install_active_for_test(binding.clone());
            let _identity =
                crate::cli::cli_config::cli_utils::install_cli_profile_identity_for_test(
                    &binding.profile_name(),
                    Some(&session.astra_user_id),
                )
                .unwrap();
            let now = astra_credentials::native::unix_now().unwrap();
            let mut jwt_header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::RS256);
            jwt_header.kid = Some("stdio-test".into());
            let rotated = jsonwebtoken::encode(
                &jwt_header,
                &serde_json::json!({
                    "iss": issuer, "sub": session.subject, "sid": session.session_id,
                    "azp": "astra-cli", "aud": ["astra-api", "aistudio-api"],
                    "iat": now, "exp": now + 900
                }),
                &encoding,
            )
            .unwrap();
            Mock::given(method("GET")).and(path("/realms/moi/protocol/openid-connect/certs"))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"keys": [{
                    "kty":"RSA", "alg":"RS256", "use":"sig", "kid":"stdio-test",
                    "n":URL_SAFE_NO_PAD.encode(key.n().to_bytes_be()), "e":URL_SAFE_NO_PAD.encode(key.e().to_bytes_be())
                }]}))).expect(1).mount(&server).await;
            let token_request = Mock::given(method("POST")).and(path("/realms/moi/protocol/openid-connect/token"))
                .respond_with(ResponseTemplate::new(if transition == "refresh_failure" {400} else {200})
                    .set_delay(Duration::from_millis(if transition == "approval_closed" {2000} else if approval {500} else {0}))
                    .set_body_json(serde_json::json!({"access_token":rotated,"refresh_token":"synthetic-rotated", "expires_in":900,"token_type":"Bearer"})))
                .expect(1).mount_as_scoped(&server).await;
            if approval {
                let owner = crate::cli::cli_config::cli_utils::cli_owner_auth_snapshot();
                let state = Arc::new(Mutex::new(AppState {
                    thread_id: Some("thread".into()),
                    ..Default::default()
                }));
                begin_turn(
                    &mut *state.lock().await,
                    None,
                    "turn",
                    Arc::new(CancellationToken::new()),
                    None,
                )
                .unwrap();
                let (tx, mut frames) = tokio::sync::mpsc::unbounded_channel();
                let writer = JsonWriter::start(move |line| {
                    let _ = tx.send(serde_json::from_str::<serde_json::Value>(line).unwrap());
                    Ok(())
                });
                let (target, mut decision) = oneshot::channel();
                let delivery = register_pending_approval(&state, "prompt", "turn", target, None)
                    .await
                    .unwrap();
                let (sent, notified) = oneshot::channel();
                sent.send(()).unwrap();
                let relay = deliver_approval(
                    delivery,
                    notified,
                    state.clone(),
                    writer.clone(),
                    "thread".into(),
                    "turn".into(),
                    "prompt".into(),
                );
                let (release, paused) = oneshot::channel();
                let pause = transition == "approval";
                tokio::spawn(async move {
                    if pause {
                        let _ = paused.await;
                    }
                    relay.await;
                });
                super::dispatch_approval(
                    &state,
                    &writer,
                    serde_json::json!("grant"),
                    "prompt".into(),
                    ApprovalResponse::AllowOnce,
                    Some((
                        astra_thin_client::ThinClient::new(&server.uri(), None).unwrap(),
                        owner,
                    )),
                )
                .await
                .unwrap();
                if transition == "approval_closed" {
                    tokio::time::timeout(
                        Duration::from_secs(5),
                        token_request.wait_until_satisfied(),
                    )
                    .await
                    .unwrap();
                    drop(decision); // Guidance supersedes this prompt, not the whole turn.
                    tokio::time::timeout(Duration::from_secs(1), async {
                        while let Some(frame) = frames.recv().await {
                            if frame["id"] == "grant" {
                                assert_eq!(frame["error"]["data"]["code"], "approval_closed");
                                return;
                            }
                        }
                        panic!("missing grant response");
                    })
                    .await
                    .expect("prompt closure must release the RPC before refresh settles");
                    assert!(
                        !state
                            .lock()
                            .await
                            .active_turn
                            .as_ref()
                            .unwrap()
                            .cancel
                            .is_cancelled()
                    );
                    assert_eq!(binding.access_token().await.unwrap(), rotated);
                    continue;
                }
                if transition == "approval_stop" {
                    tokio::time::timeout(
                        Duration::from_secs(5),
                        token_request.wait_until_satisfied(),
                    )
                    .await
                    .unwrap();
                    let params = serde_json::json!({"threadId":"thread","turnId":"turn"});
                    interrupt_matching_turn(&*state.lock().await, &params).unwrap();
                    deny_pending_approvals_for_turn(&state, "turn").await;
                    assert_eq!(decision.await.unwrap(), ApprovalResponse::Deny);
                    // Drain the rotation that already crossed the network boundary.
                    assert_eq!(binding.access_token().await.unwrap(), rotated);
                    continue;
                }
                // Longer than the SDK's entire former retry window. No premature
                // delivery, no second decision, and no blocked input dispatcher.
                assert!(
                    tokio::time::timeout(Duration::from_millis(350), &mut decision)
                        .await
                        .is_err()
                );
                // Pause after validation and removal from AppState, before the
                // tool receives the decision. Logout must still be fenced here.
                tokio::time::timeout(Duration::from_secs(5), async {
                    while state.lock().await.pending_approvals.contains_key("prompt") {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
                let logout = std::fs::File::open(store.directory().join("auth.lock")).unwrap();
                assert!(matches!(
                    logout.try_lock(),
                    Err(std::fs::TryLockError::WouldBlock)
                ));
                release.send(()).unwrap();
                assert_eq!(
                    tokio::time::timeout(Duration::from_secs(5), decision)
                        .await
                        .unwrap()
                        .unwrap(),
                    ApprovalResponse::AllowOnce
                );
                assert_eq!(store.current().unwrap().access_token, rotated);
                server.verify().await;
                continue;
            }
            let replacement_store = store.clone();
            let replacement_session = session.clone();
            Mock::given(method("POST"))
                .and(path("/agents/edge"))
                .and(header("authorization", format!("Bearer {rotated}")))
                .respond_with(move |_: &wiremock::Request| {
                    if transition == "replacement" {
                        replacement_store
                            .publish_login(
                                replacement_session.clone(),
                                &astra_credentials::native::PublicationControl::new(
                                    std::time::Duration::from_secs(5),
                                ),
                                true,
                            )
                            .unwrap();
                    }
                    ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok":true}))
                })
                .expect(usize::from(transition != "refresh_failure") as u64)
                .mount(&server)
                .await;
            let ctx = ServerContext {
                api: astra_thin_client::ThinClient::new(&server.uri(), None)
                    .unwrap()
                    .with_bearer_provider(binding),
                auth_profile: None,
                owner: None,
                default_model: None,
                system_prompt: None,
                runtime_config: Arc::new(astra_config::RuntimeConfig::default()),
            };
            let prepared =
                super::prepare_turn_auth(&ctx, &CancellationToken::new(), None, None).await;
            if transition == "rotation" {
                let (token, owner) = prepared.expect("registration and confirmed rotation");
                let owner =
                    owner.expect("registration must not downgrade native owner to static bearer");
                assert!(owner.is_current());
                assert_eq!(store.current().unwrap().generation, session.generation);
                assert_eq!(
                    token, rotated,
                    "turn admission uses the same owner's rotated bearer"
                );
                assert_eq!(
                    crate::cli::session::session_runtime::owner_access_token(
                        &ctx.api.clone().without_bearer_provider(),
                        &owner,
                        None
                    )
                    .await
                    .as_deref(),
                    Some(rotated.as_str())
                );
            } else {
                assert!(
                    prepared.is_err(),
                    "{transition} cannot admit a downgraded/static turn"
                );
            }
            server.verify().await;
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn stalled_edge_registration_interrupt_releases_turn_and_session_lease() {
        let _home = crate::test_utils::HomeGuard::temp();
        let _registry_guard = ProcessEnvGuard::remove("ASTRA_EDGE_REGISTRY");
        let (_sessions, _sessions_guard) = crate::tests::isolated_sessions_dir();
        let _credentials_guard = crate::tests::isolate_credentials();
        let mut creds = CredentialsFile::default();
        creds.profiles.insert(
            "default".to_string(),
            Profile {
                account_id: Some("test-account".to_string()),
                access_token: Some("test-token".to_string()),
                ..Default::default()
            },
        );
        save_credentials(&creds).unwrap();

        let server = MockServer::start().await;
        let request_seen = Arc::new(Notify::new());
        let seen_by_mock = request_seen.clone();
        Mock::given(method("POST"))
            .and(path("/agents/edge"))
            .respond_with(move |_: &wiremock::Request| {
                seen_by_mock.notify_one();
                ResponseTemplate::new(200).set_delay(Duration::from_secs(10))
            })
            .expect(1)
            .mount(&server)
            .await;
        let session_id = format!("app-server-edge-register-{}", uuid::Uuid::new_v4());
        let state = Arc::new(Mutex::new(AppState {
            thread_id: Some(session_id.clone()),
            ..Default::default()
        }));
        let cancel = Arc::new(CancellationToken::new());
        begin_turn(
            &mut *state.lock().await,
            Some(session_id.clone()),
            "turn-stalled",
            cancel.clone(),
            None,
        )
        .unwrap();
        let task = tokio::spawn(execute_turn_task(
            ServerContext {
                api: astra_thin_client::ThinClient::new(&server.uri(), None).unwrap(),
                auth_profile: None,
                owner: None,
                default_model: None,
                system_prompt: None,
                runtime_config: Arc::new(astra_config::RuntimeConfig::default()),
            },
            JsonWriter::default(),
            TurnRequest {
                accepted: None,
                state: state.clone(),
                thread_id: session_id.clone(),
                turn_id: "turn-stalled".to_string(),
                message: "hello".to_string(),
                params: serde_json::json!({}),
                developer_instructions: None,
                permission_mode: PermissionMode::Auto,
                action_id: None,
                cancel: cancel.clone(),
            },
        ));
        tokio::time::timeout(Duration::from_secs(5), request_seen.notified())
            .await
            .expect("Edge registration request should reach the Server");
        assert!(matches!(
            astra_services::session_journal::SessionExecutionLease::try_acquire(&session_id),
            Err(astra_services::session_journal::SessionExecutionLeaseError::Conflict { .. })
        ));

        let matched = interrupt_matching_turn(
            &*state.lock().await,
            &serde_json::json!({"threadId": session_id, "turnId": "turn-stalled"}),
        )
        .unwrap();
        assert_eq!(matched.as_deref(), Some("turn-stalled"));
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .expect("interrupted registration must settle promptly")
            .unwrap();
        assert!(state.lock().await.active_turn.is_none());
        let lease =
            astra_services::session_journal::SessionExecutionLease::try_acquire(&session_id)
                .expect("interrupted turn must release the session lease");
        drop(lease);
        begin_turn(
            &mut *state.lock().await,
            Some(session_id),
            "turn-after-interrupt",
            Arc::new(CancellationToken::new()),
            None,
        )
        .expect("the next turn must be admitted");
        server.verify().await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn stalled_edge_registration_has_a_finite_deadline() {
        let _home = crate::test_utils::HomeGuard::temp();
        let _registry_guard = ProcessEnvGuard::remove("ASTRA_EDGE_REGISTRY");
        let server = MockServer::start().await;
        let request_seen = Arc::new(Notify::new());
        let seen_by_mock = request_seen.clone();
        Mock::given(method("POST"))
            .and(path("/agents/edge"))
            .respond_with(move |_: &wiremock::Request| {
                seen_by_mock.notify_one();
                ResponseTemplate::new(200).set_delay(Duration::from_secs(60))
            })
            .expect(1)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let task = tokio::spawn(async move {
            register_edge_before_chat(
                &api,
                "test-token",
                &CancellationToken::new(),
                Duration::from_secs(10),
            )
            .await
        });
        tokio::time::timeout(Duration::from_secs(8), request_seen.notified())
            .await
            .expect("Edge registration request should reach the Server");
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(11)).await;
        let failure = task
            .await
            .unwrap()
            .expect_err("stalled registration must time out");
        assert!(failure.message.contains("timed out"));
        server.verify().await;
    }

    /// #1341 review: app-server `turn/start` reports a stale checkout with the
    /// same producer code and `retryable=false`, not `turn_failed`.
    #[tokio::test]
    #[serial_test::serial]
    async fn stale_checkout_registration_keeps_workspace_code_in_rpc_failure() {
        let _home = crate::test_utils::HomeGuard::temp();
        let _state_root = ProcessEnvGuard::remove("ASTRA_LOCAL_STATE_ROOT");
        let _registry_guard = ProcessEnvGuard::remove("ASTRA_EDGE_REGISTRY");
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/agents/edge"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok": true})))
            .expect(1)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let cancel = CancellationToken::new();
        register_edge_before_chat(&api, "test-token", &cancel, Duration::from_secs(5))
            .await
            .expect("a fresh checkout registers");
        crate::cli::edge_lifecycle::make_current_checkout_binding_stale_for_test();
        let failure =
            register_edge_before_chat(&api, "test-token", &cancel, Duration::from_secs(5))
                .await
                .expect_err("a stale checkout must not register");
        assert_eq!(
            failure.code,
            astra_runtime_env::WORKSPACE_CHECKOUT_BINDING_MISMATCH
        );
        assert!(!failure.retryable);
        assert!(!failure.committed);
        server.verify().await;
    }

    #[test]
    fn turn_start_rejects_an_unbound_thread() {
        let mut state = AppState::default();
        let failure = begin_turn(
            &mut state,
            None,
            "turn-unbound",
            Arc::new(CancellationToken::new()),
            None,
        )
        .expect_err("an unbound turn must not invent a local session ID");
        assert!(failure.message.contains("thread/start"));
        assert!(state.active_turn.is_none());
    }

    #[tokio::test]
    async fn overlapping_turn_start_is_typed_conflict_without_losing_first_turn_control() {
        let state = Arc::new(Mutex::new(AppState {
            thread_id: Some("thread-1".to_string()),
            ..Default::default()
        }));
        let first_cancel = Arc::new(CancellationToken::new());
        {
            let mut guard = state.lock().await;
            begin_turn(
                &mut guard,
                Some("thread-1".to_string()),
                "turn-first",
                first_cancel.clone(),
                Some("first instructions".to_string()),
            )
            .expect("first turn admission");
        }

        let (approval_tx, approval_rx) = oneshot::channel();
        let delivery =
            register_pending_approval(&state, "approval-first", "turn-first", approval_tx, None)
                .await
                .unwrap();
        let (notification_done, notified) = oneshot::channel();
        notification_done.send(()).unwrap();
        tokio::spawn(deliver_approval(
            delivery,
            notified,
            state.clone(),
            JsonWriter::start(|_| Ok(())),
            "thread-1".into(),
            "turn-first".into(),
            "approval-first".into(),
        ));

        let second_cancel = Arc::new(CancellationToken::new());
        let failure = {
            let mut guard = state.lock().await;
            begin_turn(
                &mut guard,
                Some("thread-1".to_string()),
                "turn-second",
                second_cancel.clone(),
                Some("second instructions".to_string()),
            )
            .expect_err("overlap must fail closed")
        };

        assert_eq!(failure.code, TURN_CONFLICT_CODE);
        assert!(failure.retryable);
        let response = response_failure_value(serde_json::json!(2), &failure);
        assert_eq!(response["error"]["code"], -32000);
        assert_eq!(response["error"]["data"]["code"], TURN_CONFLICT_CODE);
        assert_eq!(response["error"]["data"]["retryable"], true);

        let pending = {
            let mut guard = state.lock().await;
            let active = guard.active_turn.as_ref().expect("first turn stays active");
            assert_eq!(active.turn_id, "turn-first");
            assert_eq!(guard.thread_id.as_deref(), Some("thread-1"));
            assert_eq!(
                guard.developer_instructions.as_deref(),
                None,
                "turn-scoped instructions must not overwrite thread defaults"
            );
            active.cancel.cancel();
            guard
                .pending_approvals
                .remove("approval-first")
                .expect("first approval stays addressable")
        };
        pending
            .response_tx
            .send(super::PendingApprovalResponse::User(
                ApprovalResponse::AllowOnce,
                None,
            ))
            .expect("first approval receiver remains alive");
        assert!(pending.delivered.await.unwrap());

        assert!(
            first_cancel.is_cancelled(),
            "interrupt still targets first turn"
        );
        assert!(
            !second_cancel.is_cancelled(),
            "rejected turn never becomes interrupt authority"
        );
        assert_eq!(approval_rx.await.unwrap(), ApprovalResponse::AllowOnce);
    }

    #[tokio::test]
    async fn concurrent_turn_starts_admit_exactly_one_active_turn() {
        const CONTENDERS: usize = 24;
        let state = Arc::new(Mutex::new(AppState {
            thread_id: Some("thread-contended".to_string()),
            ..Default::default()
        }));
        let barrier = Arc::new(Barrier::new(CONTENDERS));
        let mut tasks = Vec::with_capacity(CONTENDERS);
        for index in 0..CONTENDERS {
            let state = state.clone();
            let barrier = barrier.clone();
            tasks.push(tokio::spawn(async move {
                let turn_id = format!("turn-{index}");
                barrier.wait().await;
                let result = {
                    let mut guard = state.lock().await;
                    begin_turn(
                        &mut guard,
                        Some("thread-contended".to_string()),
                        &turn_id,
                        Arc::new(CancellationToken::new()),
                        None,
                    )
                };
                (turn_id, result)
            }));
        }

        let mut admitted = Vec::new();
        let mut conflicts = 0;
        for task in tasks {
            let (turn_id, result) = task.await.unwrap();
            match result {
                Ok(_) => admitted.push(turn_id),
                Err(failure) => {
                    assert_eq!(failure.code, TURN_CONFLICT_CODE);
                    conflicts += 1;
                }
            }
        }

        assert_eq!(admitted.len(), 1);
        assert_eq!(conflicts, CONTENDERS - 1);
        assert_eq!(
            state
                .lock()
                .await
                .active_turn
                .as_ref()
                .map(|active| active.turn_id.as_str()),
            Some(admitted[0].as_str())
        );
    }

    #[tokio::test]
    async fn concurrent_thread_start_and_resume_conflict_without_mutating_active_thread() {
        const CONTENDERS: usize = 24;
        let state = Arc::new(Mutex::new(AppState {
            thread_id: Some("thread-active".to_string()),
            developer_instructions: Some("active instructions".to_string()),
            ..Default::default()
        }));
        {
            let mut guard = state.lock().await;
            begin_turn(
                &mut guard,
                Some("thread-active".to_string()),
                "turn-active",
                Arc::new(CancellationToken::new()),
                None,
            )
            .unwrap();
        }

        let barrier = Arc::new(Barrier::new(CONTENDERS));
        let mut tasks = Vec::with_capacity(CONTENDERS);
        for index in 0..CONTENDERS {
            let state = state.clone();
            let barrier = barrier.clone();
            tasks.push(tokio::spawn(async move {
                let method = if index % 2 == 0 {
                    "thread/start"
                } else {
                    "thread/resume"
                };
                barrier.wait().await;
                let mut guard = state.lock().await;
                set_thread_if_idle(
                    &mut guard,
                    method,
                    format!("thread-rebind-{index}"),
                    Some(format!("instructions-{index}")),
                )
            }));
        }

        for task in tasks {
            let failure = task
                .await
                .unwrap()
                .expect_err("active turn owns thread authority");
            assert_eq!(failure.code, TURN_CONFLICT_CODE);
            assert!(!failure.committed);
        }
        let guard = state.lock().await;
        assert_eq!(guard.thread_id.as_deref(), Some("thread-active"));
        assert_eq!(
            guard.developer_instructions.as_deref(),
            Some("active instructions")
        );
        assert_eq!(
            guard
                .active_turn
                .as_ref()
                .map(|active| active.turn_id.as_str()),
            Some("turn-active")
        );
    }

    #[test]
    fn turn_start_rejects_mismatched_thread_without_mutating_binding() {
        let mut state = AppState {
            thread_id: Some("thread-before-turn".to_string()),
            developer_instructions: Some("bound instructions".to_string()),
            ..Default::default()
        };
        let failure = begin_turn(
            &mut state,
            Some("thread-requested-for-turn".to_string()),
            "turn-mismatched",
            Arc::new(CancellationToken::new()),
            Some("unbound instructions".to_string()),
        )
        .expect_err("turn/start must not switch the bound session");

        assert!(failure.message.contains("thread/resume"));
        assert_eq!(state.thread_id.as_deref(), Some("thread-before-turn"));
        assert_eq!(
            state.developer_instructions.as_deref(),
            Some("bound instructions")
        );
        assert!(state.active_turn.is_none());

        let (execution_thread_id, instructions) = begin_turn(
            &mut state,
            Some("thread-before-turn".to_string()),
            "turn-on-bound-thread",
            Arc::new(CancellationToken::new()),
            None,
        )
        .expect("the matching threadId uses the established binding");
        assert_eq!(execution_thread_id, "thread-before-turn");
        assert_eq!(instructions.as_deref(), Some("bound instructions"));

        state.active_turn = None;
        let (execution_thread_id, _) = begin_turn(
            &mut state,
            None,
            "turn-without-thread-id",
            Arc::new(CancellationToken::new()),
            None,
        )
        .expect("an omitted threadId also uses the established binding");
        assert_eq!(execution_thread_id, "thread-before-turn");
    }

    #[test]
    fn uncommitted_journal_failure_is_non_retryable_without_session_authority() {
        let failure = AppServerFailure::session_persistence_failed(
            crate::cli::command_router::HeadlessSessionSettlement {
                canonical_session_id: None,
                commit_status: HeadlessCanonicalCommitStatus::NotCommitted,
                projection_repair_required: false,
                persistence_error: Some("journal append failed before commit".to_string()),
            },
        );

        assert_eq!(failure.code, SESSION_PERSISTENCE_FAILED_CODE);
        assert!(!failure.committed);
        assert!(!failure.commit_unknown);
        assert!(!failure.projection_repair_required);
        assert!(!failure.retryable);
        assert_eq!(failure.canonical_session_id, None);
        let response = response_failure_value(serde_json::json!(8), &failure);
        assert_eq!(response["error"]["data"]["committed"], false);
        assert_eq!(response["error"]["data"]["commitUnknown"], false);
        assert_eq!(response["error"]["data"]["retryable"], false);
        assert!(response["error"]["data"].get("sessionId").is_none());
        let error_params = turn_failure_params(&failure, "turn-1", "thread-before-failure");
        assert_eq!(error_params["threadId"], "thread-before-failure");
        assert!(error_params.get("sessionId").is_none());
        let terminal_params = turn_failed_params("turn-1", "thread-before-failure", &failure);
        assert_eq!(terminal_params["threadId"], "thread-before-failure");
        assert!(terminal_params.get("sessionId").is_none());
    }

    #[test]
    fn session_execution_lease_conflict_is_retryable_before_side_effects() {
        let failure = AppServerFailure::session_execution_conflict("shared-thread");
        assert_eq!(failure.code, TURN_CONFLICT_CODE);
        assert!(failure.retryable);
        assert!(!failure.committed);
        assert!(!failure.commit_unknown);
        assert_eq!(failure.canonical_session_id, None);
        let response = response_failure_value(serde_json::json!(11), &failure);
        assert_eq!(response["error"]["data"]["code"], TURN_CONFLICT_CODE);
        assert_eq!(response["error"]["data"]["retryable"], true);
        assert_eq!(response["error"]["data"]["committed"], false);
    }

    #[test]
    fn unknown_journal_commit_is_non_retryable_and_publishes_no_session_authority() {
        let failure = AppServerFailure::session_persistence_failed(
            crate::cli::command_router::HeadlessSessionSettlement {
                canonical_session_id: None,
                commit_status: HeadlessCanonicalCommitStatus::Unknown,
                projection_repair_required: false,
                persistence_error: Some("canonical commit readback is uncertain".to_string()),
            },
        );

        assert_eq!(failure.code, SESSION_COMMIT_UNKNOWN_CODE);
        assert!(!failure.committed);
        assert!(failure.commit_unknown);
        assert!(!failure.retryable);
        assert_eq!(failure.canonical_session_id, None);
        let error_params = turn_failure_params(&failure, "turn-1", "thread-before-failure");
        assert_eq!(error_params["threadId"], "thread-before-failure");
        assert_eq!(error_params["commitUnknown"], true);
        assert_eq!(error_params["retryable"], false);
        assert!(error_params.get("sessionId").is_none());
        let terminal_params = turn_failed_params("turn-1", "thread-before-failure", &failure);
        assert_eq!(terminal_params["threadId"], "thread-before-failure");
        assert_eq!(terminal_params["commitUnknown"], true);
        assert!(terminal_params.get("sessionId").is_none());
    }

    #[test]
    #[serial_test::serial]
    fn committed_turn_with_projection_failure_publishes_non_retryable_session_authority() {
        let _home = crate::tests::HomeGuard::temp();
        let sessions = dirs::home_dir().unwrap().join(".astra").join("sessions");
        std::fs::create_dir_all(&sessions).unwrap();
        let _journal_guard = astra_services::session_journal::JournalDirGuard::new(&sessions);
        crate::cli::cli_config::cli_utils::persist_profile_last_session(
            Some("default"),
            "session-before-failure",
        )
        .unwrap();

        let session_id = format!("app-server-csl-failure-{}", uuid::Uuid::new_v4());
        let lease =
            astra_services::session_journal::SessionExecutionLease::try_acquire(&session_id)
                .unwrap();
        let csl_path = crate::cli::session::session_recovery::io::csl_log_path_for(&session_id);
        std::fs::create_dir_all(&csl_path).unwrap();
        let mut result = crate::tests::stub_stream_result("answer without durable CSL");
        result.session_id = Some(session_id.clone());
        result.final_messages = vec![
            serde_json::json!({"role": "user", "content": "persist this"}),
            serde_json::json!({"role": "assistant", "content": "answer without durable CSL"}),
        ];

        let failure = persist_app_server_turn(
            Some("default"),
            Some("test-model"),
            "thread-before-failure",
            "persist this",
            &mut result,
            std::time::Instant::now(),
            Some(&lease),
        )
        .expect_err("CSL failure must withhold completion authority");

        assert_eq!(failure.code, SESSION_PROJECTION_FAILED_CODE);
        assert!(failure.message.contains("canonical continuation"));
        assert!(failure.committed);
        assert!(!failure.commit_unknown);
        assert!(failure.projection_repair_required);
        assert!(!failure.retryable);
        assert_eq!(
            failure.canonical_session_id.as_deref(),
            Some(session_id.as_str())
        );

        let mut state = AppState {
            thread_id: Some("thread-before-failure".to_string()),
            ..Default::default()
        };
        begin_turn(
            &mut state,
            Some("thread-before-failure".to_string()),
            "turn-1",
            Arc::new(CancellationToken::new()),
            None,
        )
        .unwrap();
        publish_committed_session_authority(&mut state, &failure);
        assert_eq!(state.thread_id.as_deref(), Some(session_id.as_str()));
        let duplicate = begin_turn(
            &mut state,
            Some(session_id.clone()),
            "turn-duplicate",
            Arc::new(CancellationToken::new()),
            None,
        )
        .expect_err("committed active turn cannot be re-executed before terminal publication");
        assert_eq!(duplicate.code, TURN_CONFLICT_CODE);

        let response = response_failure_value(serde_json::json!(7), &failure);
        assert_eq!(response["error"]["data"]["committed"], true);
        assert_eq!(response["error"]["data"]["projectionRepairRequired"], true);
        assert_eq!(response["error"]["data"]["retryable"], false);
        assert_eq!(response["error"]["data"]["sessionId"], session_id);

        let failure_params = turn_failure_params(&failure, "turn-1", &session_id);
        assert_eq!(failure_params["code"], SESSION_PROJECTION_FAILED_CODE);
        assert_eq!(failure_params["turnId"], "turn-1");
        assert_eq!(failure_params["threadId"], session_id);
        assert_eq!(failure_params["sessionId"], session_id);
        assert_eq!(failure_params["committed"], true);
        assert_eq!(failure_params["projectionRepairRequired"], true);
        assert_eq!(failure_params["retryable"], false);

        let terminal_params = turn_failed_params("turn-1", &session_id, &failure);
        assert_eq!(terminal_params["status"], "failed");
        assert_eq!(terminal_params["threadId"], session_id);
        assert_eq!(terminal_params["sessionId"], session_id);
        assert_eq!(terminal_params["committed"], true);
        assert_eq!(terminal_params["projectionRepairRequired"], true);
        assert_eq!(terminal_params["error"]["retryable"], false);
        assert!(
            astra_services::session_journal::read_journal(&session_id)
                .unwrap()
                .iter()
                .any(|event| event.event_type
                    == astra_services::session_journal::JournalEventType::Turn),
            "the unhappy path must specifically exercise journal success followed by CSL failure"
        );
        assert_eq!(
            crate::cli::cli_config::cli_utils::load_credentials()
                .profiles
                .get("default")
                .and_then(|profile| profile.last_session_id.as_deref()),
            Some("session-before-failure"),
            "failed settlement must not publish a new durable session pointer"
        );
    }

    #[test]
    fn approval_response_accepts_gateway_decisions() {
        assert_eq!(
            approval_response_from_params(&serde_json::json!({"decision": "allow_once"})).unwrap(),
            ApprovalResponse::AllowOnce
        );
        assert_eq!(
            approval_response_from_params(&serde_json::json!({"decision": "deny"})).unwrap(),
            ApprovalResponse::Deny
        );
    }

    #[test]
    fn approval_response_requires_explicit_decision() {
        assert!(approval_response_from_params(&serde_json::json!({})).is_err());
        assert!(approval_response_from_params(&serde_json::json!({"decision": ""})).is_err());
        for retired in [
            "allow",
            "approve",
            "approved",
            "allow-once",
            "always",
            "always_allow",
            "denied",
        ] {
            assert!(
                approval_response_from_params(&serde_json::json!({"decision": retired})).is_err(),
                "{retired}"
            );
        }
        assert!(approval_response_from_params(&serde_json::json!({"response": "deny"})).is_err());
    }

    #[test]
    fn explain_mode_from_params_accepts_verbose() {
        let params = serde_json::json!({"explain": "verbose"});
        assert_eq!(
            explain_mode_from_params(&params).unwrap(),
            ExplainMode::Verbose
        );
    }

    #[test]
    fn explain_mode_from_params_accepts_bool_true() {
        let params = serde_json::json!({"explain": true});
        assert_eq!(explain_mode_from_params(&params).unwrap(), ExplainMode::On);
    }

    #[test]
    fn explain_mode_from_params_defaults_off() {
        let params = serde_json::json!({});
        assert_eq!(explain_mode_from_params(&params).unwrap(), ExplainMode::Off);
    }

    #[test]
    fn explain_mode_from_params_rejects_invalid_string() {
        let params = serde_json::json!({"explain": "laser"});
        assert!(explain_mode_from_params(&params).is_err());
    }

    #[test]
    fn stream_event_notification_maps_typed_explain_analyze_fact() {
        let fact = astra_turn_types::ExplainAnalyzeEventV1 {
            auxiliary_usage: None,
            auxiliary_details: None,
            schema_version: astra_turn_types::EXPLAIN_ANALYZE_SCHEMA_VERSION,
            event_id: "clock-1:1".into(),
            run_id: "run-1".into(),
            turn_id: "turn-1".into(),
            node_id: "turn-1".into(),
            parent_node_id: None,
            dependency_node_ids: Vec::new(),
            producer_id: "server-loop".into(),
            clock_domain_id: "clock-1".into(),
            kind: astra_turn_types::ExplainAnalyzeNodeKindV1::Turn,
            round_index: None,
            attempt_index: None,
            label: "User turn".into(),
            transition: astra_turn_types::ExplainAnalyzeTransitionV1::Started,
            elapsed_ms: 0,
            start_elapsed_ms: None,
            duration_ms: None,
            outcome: None,
            decision_detail: None,
            usage: None,
            context: None,
            coverage_gaps: Vec::new(),
        };
        let (method, params) =
            stream_event_notification(&StreamEvent::ExplainAnalyze(fact.clone()))
                .expect("notification");
        assert_eq!(method, "turn/explainAnalyze");
        assert_eq!(params["type"], "explain_analyze");
        assert_eq!(params["event_id"], fact.event_id);
        assert_eq!(params["schema_version"], 1);
        assert!(params.get("text").is_none());
    }

    #[test]
    fn stream_event_notification_maps_run_input_identity() {
        let (method, params) = stream_event_notification(&StreamEvent::UserIntentApplied {
            intent_id: "input-3".into(),
            delivery: astra_turn_types::UserIntentDelivery::GuideCurrentRun,
            status: astra_turn_types::UserIntentStatus::Applied,
            event_index: 3,
            content: "use the failing test first".into(),
        })
        .expect("notification");
        assert_eq!(method, "turn/userIntentApplied");
        assert_eq!(params["intentId"], "input-3");
        assert_eq!(params["delivery"], "guide_current_run");
        assert_eq!(params["status"], "applied");
        assert_eq!(params["eventIndex"], 3);
        assert_eq!(params["content"], "use the failing test first");
    }

    #[tokio::test]
    async fn join_or_abort_app_server_task_does_not_wait_for_open_channel() {
        let (_tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<()>();
        let task = tokio::spawn(async move { while rx.recv().await.is_some() {} });
        let started = std::time::Instant::now();

        join_or_abort_app_server_task(task, Duration::from_millis(10)).await;

        assert!(started.elapsed() < Duration::from_secs(1));
    }
}
