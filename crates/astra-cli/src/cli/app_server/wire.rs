//! The only public stdio contract. Internal turn events are projected at the pipe boundary.
use super::*;
use astra_credentials::native::AccessMiss;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{collections::HashSet, path::PathBuf, sync::Mutex as StdMutex};

pub(super) const MAX_FRAME: usize = 8 * 1024 * 1024;

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Caller {
    pub(super) api_url: String,
    pub(super) login: String,
    pub(super) account_id: String,
    pub(super) revision: String,
    pub(super) offering_id: String,
    pub(super) timeout_seconds: u32,
    pub(super) hard_turn_limit: u32,
    #[serde(default)]
    pub(super) workspace: Option<PathBuf>,
    #[serde(default)]
    pub(super) tools: Vec<String>,
    #[serde(default)]
    pub(super) approvals: bool,
    #[serde(default)]
    pub(super) guide: bool,
    #[serde(default)]
    pub(super) interrupt: bool,
    #[serde(default)]
    pub(super) read_only: bool,
    #[serde(default)]
    pub(super) images: bool,
    #[serde(default)]
    pub(super) artifact_refs: bool,
    #[serde(skip)]
    pub(super) name: String,
    #[serde(skip)]
    pub(super) bound: Option<String>,
}

impl Caller {
    pub(super) fn bind_login(&self) -> Result<(), AccessMiss> {
        crate::cli::native_auth::bind_stdio_caller_auth(
            &self.api_url,
            &self.login,
            &self.account_id,
        )
    }

    pub(super) fn load(name: &str, bound: Option<String>) -> Result<Self, String> {
        if name.is_empty()
            || name.len() > 80
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
        {
            return Err("Invalid --caller-profile".into());
        }
        let file = dirs::home_dir()
            .ok_or("Missing home directory")?
            .join(".astra/callers")
            .join(format!("{name}.json"));
        let data = std::fs::read(file).map_err(|_| "Cannot read caller profile")?;
        let mut p: Self = astra_turn_types::parse_unique_json(&data)
            .and_then(serde_json::from_value)
            .map_err(|_| "Invalid caller profile")?;
        if [
            &p.login,
            &p.api_url,
            &p.account_id,
            &p.revision,
            &p.offering_id,
        ]
        .iter()
        .any(|v| v.trim().is_empty() || v.trim() != v.as_str())
            || p.timeout_seconds < 2
            || p.hard_turn_limit == 0
            || p.tools.iter().any(|tool| {
                tool.is_empty() || !tool.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
            })
            || (p.workspace.is_none() && (!p.tools.is_empty() || p.approvals))
            || (p.read_only
                && (bound.is_none()
                    || p.approvals
                    || p.guide
                    || p.interrupt
                    || p.workspace.is_some()))
            || bound
                .as_deref()
                .is_some_and(|id| astra_core::session_id::validate(id).is_err())
        {
            return Err("Inconsistent caller grant or thread binding".into());
        }
        if let Some(root) = &p.workspace
            && (!root.is_absolute()
                || !root.is_dir()
                || root.canonicalize().ok().as_ref() != Some(root))
        {
            return Err("Use a canonical workspace directory".into());
        }
        p.name = name.into();
        p.bound = bound;
        Ok(p)
    }

    fn mode(&self) -> &'static str {
        if self.workspace.is_some() {
            "scoped_tools_v1"
        } else {
            "model_only_v1"
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Grant {
    pub(crate) offering: String,
    pub(crate) tools: Option<Vec<String>>,
    /// Canonical workspace authorized by the caller profile, not the session.
    pub(crate) workspace: Option<PathBuf>,
    pub(crate) hard_limit: u32,
    pub(crate) prompt: bool,
}
impl Grant {
    pub(crate) fn apply(&self, body: &mut Value) -> Result<(), String> {
        let seconds = body["execution_time_budget"]["remaining_seconds"]
            .as_u64()
            .unwrap_or_default();
        if seconds == 0 {
            return Err("Execution deadline elapsed before admission".into());
        }
        let mode = if let Some(tools) = &self.tools {
            if let Some(ctx) = body["context"].as_object_mut() {
                ctx.retain(|k, _| matches!(k.as_str(), "edge_profile" | "edge_tools" | "thinking"));
                if let Some(schemas) = ctx.get_mut("edge_tools").and_then(Value::as_array_mut) {
                    schemas.retain(|s| {
                        s["function"]["name"]
                            .as_str()
                            .or(s["name"].as_str())
                            .is_some_and(|n| tools.iter().any(|t| t == n))
                    });
                }
            }
            let enabled = body["enabled_tools"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|v| tools.iter().any(|t| *v == t))
                .cloned()
                .collect::<Vec<_>>();
            body["enabled_tools"] = json!(enabled);
            body["allow_tools"] = json!(tools);
            "scoped_tools_v1"
        } else {
            body["allow_tools"] = json!([]);
            body["enabled_tools"] = json!([]);
            "model_only_v1"
        };
        let obj = body.as_object_mut().ok_or("Invalid admission facts")?;
        for key in [
            "requested_model_policy",
            "runtime_system_prompt",
            "user_intent",
            "plan_subtask_id",
            "is_plan_subtask",
            "completion_checks",
            "agent_id",
        ] {
            obj.remove(key);
        }
        body["model_selection"] = json!({"offering_id":self.offering});
        body["allow_skills"] = json!([]);
        body["allow_skill_sources"] = json!([]);
        body["execution_policy"] = json!({"external_invocation":mode,"turn_intent":"fixed_default","skill_auto_route":"disabled"});
        body["execution_budget"] = json!({"hard_turn_limit":self.hard_limit});
        body["interaction_mode"] = json!(if self.prompt { "prompt" } else { "deny" });
        body["interactive_client"] = json!(self.prompt);
        Ok(())
    }
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Init {
    protocol_version: String,
    #[serde(default)]
    approvals: bool,
}
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Create {
    action_scope: String,
}
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Resume {
    action_scope: String,
    thread_id: String,
}
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Key {
    output_schema: Option<Value>,
    action_scope: String,
    thread_id: String,
    action_id: String,
}
#[derive(Deserialize, JsonSchema, Default)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Budget {
    timeout_seconds: Option<u32>,
    hard_turn_limit: Option<u32>,
}
#[derive(Deserialize, JsonSchema)]
#[serde(
    tag = "type",
    deny_unknown_fields,
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
enum Part {
    ArtifactRef {
        handle: String,
    },
    Text {
        text: String,
    },
    Image {
        media_type: String,
        data_base64: String,
    },
}
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Start {
    output_schema: Option<Value>,
    action_scope: String,
    thread_id: String,
    action_id: String,
    input: Vec<Part>,
    #[serde(default)]
    budget: Budget,
    allow_tools: Option<Vec<String>>,
    permission_mode: Option<String>,
    offering_id: Option<String>,
}
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Guide {
    run_id: Option<String>,
    action_scope: String,
    thread_id: String,
    action_id: String,
    intent_id: String,
    text: String,
}
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Decision {
    action_scope: String,
    thread_id: String,
    action_id: String,
    approval_id: String,
    decision: String,
}

#[derive(Deserialize, JsonSchema)]
#[serde(tag = "method", content = "params", deny_unknown_fields)]
enum Call {
    #[serde(rename = "initialize")]
    Init(Init),
    #[serde(rename = "thread/start")]
    Create(Create),
    #[serde(rename = "thread/resume")]
    Resume(Resume),
    #[serde(rename = "turn/start")]
    Start(Start),
    #[serde(rename = "turn/observe")]
    Observe(Key),
    #[serde(rename = "turn/interrupt")]
    Interrupt(Key),
    #[serde(rename = "turn/guide")]
    Guide(Guide),
    #[serde(rename = "approval/respond")]
    Approval(Decision),
}
#[derive(Serialize, JsonSchema)]
#[serde(untagged)]
enum Frame<'a> {
    Result {
        jsonrpc: &'static str,
        id: Value,
        result: Value,
    },
    Error {
        jsonrpc: &'static str,
        id: Value,
        error: Value,
    },
    Event {
        jsonrpc: &'static str,
        method: &'a str,
        params: Value,
    },
}

pub(super) struct Accepted {
    pub grant: Grant,
    pub images: Vec<Value>,
    pub text: String,
    pub artifacts: Vec<(String, String)>,
    pub schema: Option<String>,
    pub clock: crate::cli::chat_stream::ExecutionTimeBudgetClock,
}

#[derive(Default, Debug)]
struct Pending {
    ids: HashSet<String>,
    attachment: Option<Attachment>,
}
#[derive(Debug)]
struct Attachment {
    id: String,
    thread: String,
    action: String,
    run: Option<String>,
    text: Option<String>,
    usage: Option<Value>,
    artifacts: Vec<Value>,
    output_schema: Option<Value>,
    overflow: bool,
    confirmed: bool,
}
#[derive(Debug)]
pub(super) struct Connection {
    login: Result<(), AccessMiss>,
    pub caller: Caller,
    pub terminal_lost: tokio_util::sync::CancellationToken,
    pending: StdMutex<Pending>,
}
impl Connection {
    pub fn new(caller: Caller, login: Result<(), AccessMiss>) -> Self {
        Self {
            caller,
            login,
            terminal_lost: Default::default(),
            pending: Default::default(),
        }
    }
    pub fn claim(&self, id: &str) -> bool {
        let mut p = self.pending.lock().unwrap();
        p.ids.len() < 256 && p.ids.insert(id.into())
    }
    pub fn attach(&self, id: &Value, thread: &str, action: &str, schema: Option<&Value>) -> Value {
        let mut p = self.pending.lock().unwrap();
        p.attachment = Some(Attachment {
            id: id.as_str().unwrap().into(),
            thread: thread.into(),
            action: action.into(),
            run: None,
            text: None,
            usage: None,
            artifacts: vec![],
            output_schema: schema.cloned(),
            overflow: false,
            confirmed: false,
        });
        json!({"threadId":thread,"actionId":action,"requestId":id})
    }
    pub fn active(&self) -> Option<Value> {
        self.pending
            .lock()
            .unwrap()
            .attachment
            .as_ref()
            .map(|a| json!({"threadId":a.thread,"actionId":a.action,"requestId":a.id}))
    }
    pub fn bind_terminal(&self, run: &str) {
        if let Some(a) = self.pending.lock().unwrap().attachment.as_mut() {
            a.run = Some(run.into());
        }
    }
    pub fn confirmed(&self, yes: bool) {
        if let Some(a) = self.pending.lock().unwrap().attachment.as_mut() {
            a.confirmed = yes;
        }
    }

    pub fn project(&self, mut obj: Value) -> Result<Option<String>, String> {
        let mut p = self.pending.lock().unwrap();
        let frame = if let Some(method) = obj["method"].as_str().map(str::to_owned) {
            if matches!(
                method.as_str(),
                "item/reasoning/textDelta" | "turn/runtimeFeedback"
            ) {
                return Ok(None);
            }
            let mut params = obj["params"].take();
            if p.attachment.is_none() && method != "thread/started" {
                return Ok(None);
            }
            if let Some(a) = p.attachment.as_mut() {
                if params
                    .get("turnId")
                    .and_then(Value::as_str)
                    .is_some_and(|v| v != a.action)
                {
                    return Ok(None);
                }
                if let Some(fields) = params.as_object_mut() {
                    fields.remove("turnId");
                    fields.remove("turn");
                }
                params["threadId"] = json!(a.thread);
                params["actionId"] = json!(a.action);
                params["requestId"] = json!(a.id);
                if let Some(approval) = params.get_mut("approval").and_then(Value::as_object_mut) {
                    approval.remove("turnId");
                    approval.insert("actionId".into(), json!(a.action));
                }
                if method == "turn/runBound" {
                    let run = params["runId"].as_str().ok_or("missing Run")?;
                    if a.run.as_deref().is_some_and(|r| r != run) {
                        return Err("Run binding changed".into());
                    }
                    a.run = Some(run.into());
                }
                if let Some(run) = &a.run {
                    params["runId"] = json!(run);
                }
                match method.as_str() {
                    "item/completed" if params["item"]["type"] == "agentMessage" => {
                        a.text = params["item"]["text"].as_str().map(String::from)
                    }
                    "thread/tokenUsage/updated" => {
                        a.usage = Some(params["tokenUsage"]["last"].clone())
                    }
                    "turn/artifactPublication" if a.artifacts.len() < 128 => {
                        a.artifacts.push(obj_publication(&params))
                    }
                    "turn/artifactPublication" => a.overflow = true,
                    "turn/completed" => {
                        if a.run.is_none()
                            && params["status"] != "cancelled"
                            && params["error"].is_null()
                        {
                            return Err("missing Run evidence".into());
                        }
                        params["basis"] = json!(if a.run.is_some() {
                            "run"
                        } else if params["status"] == "cancelled" {
                            "stopped_before_admission"
                        } else {
                            "attempt_rejected"
                        });
                        params["output"] = if let Some(text) = a.text.take() {
                            structured::project(a.output_schema.as_ref(), text, &mut params)
                        } else if a.run.is_none() {
                            json!([])
                        } else {
                            params["outputError"] = json!({"code":"output_unavailable"});
                            Value::Null
                        };
                        params["toolOutcomesConfirmed"] = json!(a.confirmed);
                        params["artifacts"] =
                            if a.overflow || (a.artifacts.is_empty() && a.run.is_some()) {
                                Value::Null
                            } else {
                                json!(a.artifacts)
                            };
                        params["usage"] = a.usage.take().unwrap_or(Value::Null);
                        params["refreshThread"] = json!(params["refreshThread"] == true);
                        if params["error"].is_null() {
                            params["error"] = Value::Null;
                        } else if params["error"]["code"].is_null() {
                            params["error"]["code"] = json!("run_failed");
                            params["error"]["retryable"] = json!(false);
                        }
                    }
                    _ => {}
                }
                if matches!(method.as_str(), "turn/completed" | "turn/deferred") {
                    let closed = p.attachment.take().unwrap();
                    p.ids.remove(&closed.id);
                }
            }
            if method == "thread/started" {
                params = json!({"threadId":params["thread"]["id"]});
            }
            let mut line = serde_json::to_string(&Frame::Event {
                jsonrpc: "2.0",
                method: &method,
                params: params.clone(),
            })
            .map_err(|e| e.to_string())?;
            if line.len() > MAX_FRAME && method == "turn/completed" {
                params["output"] = Value::Null;
                params["outputError"] = json!({"code":"output_too_large"});
                params["artifacts"] = Value::Null;
                line = json!({"jsonrpc":"2.0","method":method,"params":params}).to_string();
            }
            if line.len() > MAX_FRAME {
                return Err("stdio event exceeds frame limit".into());
            }
            return Ok(Some(line));
        } else {
            let id = obj["id"].take();
            if let Some(key) = id.as_str()
                && p.attachment.as_ref().is_none_or(|a| a.id != key)
            {
                p.ids.remove(key);
            }
            if let Some(mut error) = obj.get_mut("error").map(Value::take) {
                if error["code"].is_null() {
                    error["code"] = json!(-32602);
                }
                Frame::Error {
                    jsonrpc: "2.0",
                    id,
                    error,
                }
            } else {
                let mut result = obj["result"].take();
                if let Some(thread) = result.pointer("/thread/id") {
                    result = json!({"threadId":thread});
                }
                Frame::Result {
                    jsonrpc: "2.0",
                    id,
                    result,
                }
            }
        };
        let line = serde_json::to_string(&frame).map_err(|e| e.to_string())?;
        if line.len() > MAX_FRAME {
            return Err("stdio response exceeds frame limit".into());
        }
        Ok(Some(line))
    }
}
fn obj_publication(params: &Value) -> Value {
    let mut value = params.clone();
    if let Some(map) = value.as_object_mut() {
        for key in ["requestId", "threadId", "actionId", "runId"] {
            map.remove(key);
        }
    }
    value
}

#[derive(Default)]
pub(super) struct Handshake {
    methods: Vec<&'static str>,
    scope: Option<String>,
    approvals: bool,
    images: bool,
    thread: Option<String>,
    created: bool,
}

pub(super) enum Dispatch {
    Reply(Value),
    Start(Accepted),
    AuthorizeGrant(CliOwnerAuthSnapshot),
    Continue,
}
#[derive(Debug)]
pub(super) struct Reject(pub i32, pub &'static str, pub Option<usize>);
impl Reject {
    pub fn invalid() -> Self {
        Self(-32602, "invalid_params", None)
    }
    fn denied() -> Self {
        Self(-32000, "scope_denied", None)
    }
    fn unsupported(index: usize) -> Self {
        Self(-32000, "unsupported_input", Some(index))
    }
    pub fn response(&self, id: Value) -> Value {
        let mut data = json!({"code":self.1,"retryable":self.1 == "credentials_busy"});
        if let Some(index) = self.2 {
            data["partIndex"] = json!(index);
        }
        if self.1 == "unsupported_protocol_version" {
            data["supportedVersions"] = json!(["1"]);
        }
        json!({"id":id,"error":{"code":self.0,"message":self.1,"data":data}})
    }
}
impl Handshake {
    pub fn bind(&mut self, thread: &str) {
        self.thread = Some(thread.into());
        self.created = true;
    }
    pub async fn check(
        &mut self,
        ctx: &mut ServerContext,
        wire: &Connection,
        method: &str,
        params: &mut Value,
        raw: &str,
    ) -> Result<Dispatch, Reject> {
        let caller = &wire.caller;
        if method == "initialize" {
            if self.scope.is_some() {
                return Err(Reject(-32000, "already_initialized", None));
            }
            if params["protocolVersion"] != "1" {
                return Err(Reject(-32000, "unsupported_protocol_version", None));
            }
        } else if self.scope.is_none() {
            return Err(Reject(-32000, "not_initialized", None));
        }
        if let Some(schema) = params.get_mut("outputSchema") {
            structured::validate(raw, schema)?;
        }
        if method == "turn/start"
            && let Some(parts) = params["input"].as_array()
        {
            for (i, item) in parts.iter().enumerate() {
                if serde_json::from_value::<Part>(item.clone()).is_err() {
                    return Err(Reject::unsupported(i));
                }
            }
        }
        let call = serde_json::from_value::<Call>(json!({"method":method,"params":params}))
            .map_err(|_| {
                if matches!(
                    method,
                    "initialize"
                        | "thread/start"
                        | "thread/resume"
                        | "turn/start"
                        | "turn/observe"
                        | "turn/interrupt"
                        | "turn/guide"
                        | "approval/respond"
                ) {
                    Reject::invalid()
                } else {
                    Reject(-32601, "method_not_found", None)
                }
            })?;
        let credentials = || Reject(-32000, "credentials_unavailable", None);
        if let Call::Init(init) = call {
            let login = match wire.login {
                Err(AccessMiss::CredentialBusy) => caller.bind_login(),
                result => result,
            };
            login.map_err(|miss| match miss {
                AccessMiss::CredentialBusy => Reject(-32000, "credentials_busy", None),
                _ => credentials(),
            })?;
            let (token, owner) = ctx.auth_snapshot().await.map_err(|failure| {
                if failure.code == "credentials_busy" {
                    Reject(-32000, failure.code, None)
                } else {
                    credentials()
                }
            })?;
            if owner.server_account_id.as_deref() != Some(caller.account_id.as_str()) {
                return Err(credentials());
            }
            let scope = ctx.chat_action_scope(&owner).ok_or_else(credentials)?;
            let mut methods = vec!["turn/observe"];
            self.approvals = init.approvals && caller.approvals;
            let mut caps = json!({"maxActiveTurns":1,"inputTypes":[],"permissionModes":[],"approvalDecisions":[],"artifactTypes":[],"outputSchema":true,"outputSchemaProfile":"astra-bounded-v1","toolResults":"summary","limits":{"maxFrameBytes":MAX_FRAME,"timeoutSeconds":caller.timeout_seconds,"hardTurnLimit":caller.hard_turn_limit}});
            if !caller.read_only {
                let available = tokio::time::timeout(
                    Duration::from_secs(10),
                    ctx.api.get_bearer_path_query_json::<Value>(
                        &token,
                        astra_thin_client::paths::RUNTIME_CAPABILITIES,
                        &[],
                    ),
                )
                .await
                .ok()
                .and_then(Result::ok);
                let offering = tokio::time::timeout(
                    Duration::from_secs(10),
                    session_runtime::fetch_model_catalog(&ctx.api, Some(&token)),
                )
                .await
                .ok()
                .and_then(Result::ok)
                .and_then(|rows| {
                    rows.into_iter()
                        .find(|entry| entry.offering_id == caller.offering_id)
                });
                self.images = caller.images
                    && offering
                        .as_ref()
                        .is_some_and(|entry| entry.supports_image_input);
                if offering.is_some()
                    && available
                        .as_ref()
                        .and_then(|v| v["external_invocation"].as_array())
                        .is_some_and(|modes| modes.iter().any(|v| v == caller.mode()))
                {
                    methods.push(if caller.bound.is_some() {
                        "thread/resume"
                    } else {
                        "thread/start"
                    });
                    methods.push("turn/start");
                    caps["executionMode"] = json!(caller.mode());
                    caps["offeringId"] = json!(caller.offering_id);
                    caps["allowTools"] = json!(caller.tools);
                    caps["inputTypes"] = if self.images {
                        json!(["text", "image"])
                    } else {
                        json!(["text"])
                    };
                    if caller.artifact_refs {
                        caps["inputTypes"]
                            .as_array_mut()
                            .unwrap()
                            .push(json!("artifactRef"));
                        caps["artifactTypes"] = json!(["explain_analyze_snapshot"]);
                    }
                    caps["permissionModes"] = json!(["deny"]);
                    if self.approvals {
                        methods.push("approval/respond");
                        caps["permissionModes"] = json!(["deny", "prompt"]);
                        caps["approvalDecisions"] = json!(["allow_once", "deny"]);
                    }
                } else if caller.bound.is_none() {
                    return Err(Reject(-32000, "capability_unavailable", None));
                }
                if caller.interrupt {
                    methods.push("turn/interrupt");
                }
                if caller.guide {
                    methods.push("turn/guide");
                }
            }
            self.methods = methods.clone();
            caps["methods"] = json!(methods);
            self.scope = Some(scope.clone());
            ctx.owner = Some(owner);
            self.thread = caller.bound.clone();
            return Ok(Dispatch::Reply(
                json!({"protocolVersion":init.protocol_version,"callerRevision":caller.revision,"serverInfo":{"name":"astra-cli","version":env!("CARGO_PKG_VERSION")},"actionScope":scope,"capabilities":caps}),
            ));
        }
        if !self.methods.contains(&method)
            || params["actionScope"].as_str() != self.scope.as_deref()
        {
            return Err(Reject::denied());
        }
        if method != "thread/start"
            && (self.thread.is_none() || self.thread.as_deref() != params["threadId"].as_str())
        {
            return Err(Reject::denied());
        }
        if let Some(action) = params.get("actionId")
            && !action.as_str().is_some_and(|v| {
                uuid::Uuid::parse_str(v)
                    .is_ok_and(|id| id.get_version_num() == 4 && id.to_string() == v)
            })
        {
            return Err(Reject::invalid());
        }
        // Only the login bound at initialize may control this attachment.
        // An account-derived scope alone survives logout and re-login.
        let owner = ctx.owner.as_ref().ok_or_else(credentials)?;
        let validate = || {
            if !owner.is_current() {
                return Err(AccessMiss::AccountChanged);
            }
            if let Some(binding) = &owner.native_binding {
                if binding.try_account_id().map_err(|e| e.access_miss())? != caller.account_id {
                    return Err(AccessMiss::AccountChanged);
                }
                Ok(())
            } else {
                let binding = owner
                    .legacy_binding
                    .as_ref()
                    .ok_or(AccessMiss::Unavailable)?;
                let control = matches!(&call, Call::Interrupt(_) | Call::Approval(_));
                match binding.try_validate(control) {
                    // The worker waits for the bearer after checking the login here.
                    Err(AccessMiss::RefreshInProgress)
                        if matches!(&call, Call::Start(_) | Call::Observe(_)) =>
                    {
                        Ok(())
                    }
                    result => result,
                }
            }
        };
        // Let a concurrent local reader finish. Never wait for a refresh
        // or join the credential store's blocking lock queue.
        let mut result = validate();
        for millis in [1, 4, 10] {
            if result != Err(AccessMiss::CredentialBusy) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(millis)).await;
            result = validate();
        }
        if owner.legacy_binding.is_some() {
            result = session_runtime::resolve_legacy_read(owner, result).await;
        }
        result.map_err(|miss| {
            if miss.is_transient() {
                Reject(-32000, "credentials_busy", None)
            } else {
                credentials()
            }
        })?;
        match call {
            Call::Start(start) => {
                let timeout = start
                    .budget
                    .timeout_seconds
                    .unwrap_or(caller.timeout_seconds);
                let hard_limit = start
                    .budget
                    .hard_turn_limit
                    .unwrap_or(caller.hard_turn_limit);
                let prompt = match start.permission_mode.as_deref().unwrap_or("deny") {
                    "prompt" if self.approvals => true,
                    "deny" => false,
                    _ => return Err(Reject::denied()),
                };
                let tools = start.allow_tools.unwrap_or_else(|| caller.tools.clone());
                if tools.iter().any(|t| !caller.tools.contains(t))
                    || start
                        .offering_id
                        .as_ref()
                        .is_some_and(|s| s != &caller.offering_id)
                    || timeout < 2
                    || timeout > caller.timeout_seconds
                    || hard_limit == 0
                    || hard_limit > caller.hard_turn_limit
                {
                    return Err(Reject::denied());
                }
                let deadline = tokio::time::Instant::now() + Duration::from_secs(timeout as u64);
                let mut parts = Vec::new();
                let mut handles = Vec::new();
                for (index, part) in start.input.into_iter().enumerate() {
                    match part {
                        Part::ArtifactRef { handle }
                            if caller.artifact_refs && handles.len() < 4 =>
                        {
                            let path = structured::artifact_path(&start.thread_id, &handle)?;
                            handles.push((handle, path))
                        }
                        Part::ArtifactRef { .. } => return Err(Reject::unsupported(index)),
                        Part::Text { .. } if index != 0 => return Err(Reject::unsupported(index)),
                        _ if !handles.is_empty() => return Err(Reject::unsupported(index)),
                        _ => parts.push(part),
                    }
                }
                let (text, images) = if parts.is_empty() && !handles.is_empty() {
                    (String::new(), vec![])
                } else {
                    parse_input(parts, self.images)?
                };
                tracing::info!(caller=%caller.name, revision=%caller.revision,account=%caller.account_id,thread=%start.thread_id,action=%start.action_id,mode=caller.mode(),timeout,hard_limit,?tools,"external invocation");
                Ok(Dispatch::Start(Accepted {
                    text,
                    artifacts: handles,
                    schema: start.output_schema.map(|schema| schema.to_string()),
                    images,
                    grant: Grant {
                        offering: caller.offering_id.clone(),
                        tools: caller.workspace.as_ref().map(|_| tools),
                        workspace: caller.workspace.clone(),
                        hard_limit,
                        prompt,
                    },
                    clock: crate::cli::chat_stream::ExecutionTimeBudgetClock::new(
                        deadline,
                        Duration::from_millis(250),
                        Duration::from_millis(100),
                    ),
                }))
            }
            Call::Approval(d) if !matches!(d.decision.as_str(), "allow_once" | "deny") => {
                Err(Reject::denied())
            }
            Call::Approval(d) if wire.active().is_none_or(|a| a["actionId"] != d.action_id) => {
                Err(Reject(-32000, "approval_closed", None))
            }
            // A local grant may execute without a subsequent Server request.
            // Both login types must prove bearer freshness before delivery.
            Call::Approval(d) if d.decision == "allow_once" => {
                Ok(Dispatch::AuthorizeGrant(owner.clone()))
            }
            Call::Create(_) if self.created => Err(Reject::denied()),
            Call::Create(_) => {
                self.created = true;
                Ok(Dispatch::Continue)
            }
            _ => Ok(Dispatch::Continue),
        }
    }
}

fn parse_input(input: Vec<Part>, images_allowed: bool) -> Result<(String, Vec<Value>), Reject> {
    use astra_services::image_input::*;
    use base64::{Engine, engine::general_purpose::STANDARD};
    let mut text = String::new();
    let mut parts = Vec::new();
    let mut total = 0;
    for (i, part) in input.into_iter().enumerate() {
        match part {
            Part::Text { text: t } if i == 0 && !t.trim().is_empty() => text = t,
            Part::Image {
                media_type,
                data_base64,
            } if images_allowed && parts.len() < MAX_IMAGE_PARTS => {
                let bytes = STANDARD
                    .decode(&data_base64)
                    .map_err(|_| Reject::unsupported(i))?;
                total += bytes.len();
                if total > MAX_MESSAGE_IMAGE_BYTES
                    || bytes.len() > max_image_bytes().map_err(|_| Reject::invalid())?
                    || detect_image_mime(&bytes) != Some(media_type.as_str())
                {
                    return Err(Reject::unsupported(i));
                }
                parts.push(json!({"type":"image_url","image_url":{"url":format!("data:{media_type};base64,{data_base64}")}}));
            }
            _ => return Err(Reject::unsupported(i)),
        }
    }
    if text.is_empty() && parts.is_empty() {
        return Err(Reject::invalid());
    }
    Ok((text, parts))
}

pub(super) fn lines<R: BufRead>(mut reader: R) -> impl Iterator<Item = std::io::Result<String>> {
    use std::io::Read;
    std::iter::from_fn(move || {
        let mut bytes = Vec::new();
        match reader
            .by_ref()
            .take((MAX_FRAME + 1) as u64)
            .read_until(b'\n', &mut bytes)
        {
            Ok(0) => None,
            Ok(_) if bytes.pop() != Some(b'\n') => Some(Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "oversized or incomplete frame",
            ))),
            Ok(_) => Some(String::from_utf8(bytes).map_err(|_| {
                std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid UTF-8")
            })),
            Err(e) => Some(Err(e)),
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn stdio_contract_schema() {
        let mut schema = json!({"requests":schemars::schema_for!(Call),"frames":schemars::schema_for!(Frame),"profile":schemars::schema_for!(Caller)});
        let id = json!({"type":"string","minLength":1,"maxLength":MAX_RPC_ID_BYTES});
        for variant in schema["requests"]["oneOf"].as_array_mut().unwrap() {
            variant["properties"]["jsonrpc"] = json!({"const":"2.0"});
            variant["properties"]["id"] = id.clone();
            variant["required"]
                .as_array_mut()
                .unwrap()
                .extend([json!("jsonrpc"), json!("id")]);
        }
        for variant in schema["frames"]["anyOf"].as_array_mut().unwrap() {
            let props = &mut variant["properties"];
            props["jsonrpc"] = json!({"const":"2.0"});
            if props.get("result").is_some() {
                props["id"] = id.clone();
                props["result"] = json!({"type":"object"});
            } else if props.get("error").is_some() {
                props["id"] = json!({"anyOf":[id,{"type":"null"}]});
                props["error"] = json!({"type":"object","required":["code","message","data"],"properties":{
                  "code":{"type":"integer"},"message":{"type":"string"},
                  "data":{"type":"object","required":["code","retryable"],"properties":{"code":{"type":"string"},"retryable":{"type":"boolean"}}}
                }});
            } else {
                props["params"] = json!({"type":"object"});
                variant["if"] = json!({"properties":{"method":{"const":"turn/completed"}}});
                variant["then"] = json!({"properties":{"params":{"required":["actionId","threadId","requestId","basis","status","output","usage","artifacts","error","refreshThread","toolOutcomesConfirmed"],"properties":{
                    "basis":{"enum":["run","stopped_before_admission","attempt_rejected"]},
                    "actionId":{"type":"string","format":"uuid"},"threadId":{"type":"string"},"requestId":id,
                    "status":{"type":"string"},"output":{"type":["array","null"]},"toolOutcomesConfirmed":{"type":"boolean"},"refreshThread":{"type":"boolean"}
                }}}});
            }
        }
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../packages/sdk/stdio-v1.schema.json");
        let output = serde_json::to_string_pretty(&schema).unwrap() + "\n";
        if std::env::var_os("ASTRA_UPDATE_STDIO_SCHEMA").is_some() {
            std::fs::write(&path, &output).unwrap();
        }
        assert_eq!(std::fs::read_to_string(path).unwrap(), output);
    }
    #[test]
    fn bounded_input() {
        assert!(
            lines(std::io::Cursor::new(vec![b'x'; MAX_FRAME + 2]))
                .next()
                .unwrap()
                .is_err()
        );
        assert!(
            parse_input(
                vec![Part::Image {
                    media_type: "image/png".into(),
                    data_base64: "eA==".into()
                }],
                true
            )
            .is_err()
        );
        assert!(
            parse_input(
                vec![
                    Part::Text { text: "a".into() },
                    Part::Text { text: "b".into() }
                ],
                false
            )
            .is_err()
        );
    }
}
