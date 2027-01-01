//! Opt-in pre-client context. Each turn keeps only hashes, never a second
//! in-memory history. References are scoped to the same Run and checked
//! against the projected request on read. No arbitrary JSON enters the share.
use super::TurnEventBuffer;
use crate::event_ingestion::{TRACE_BODY_MAX_BYTES, TraceBody, TraceBodyStatus};
use astra_text_utils::credential_redaction::redact_credentials_in_json_with_embedded_json;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const MAX_CHAIN: usize = 16;
#[derive(Default)]
pub(super) struct Prefix {
    run: String,
    event: String,
    messages: Vec<[u8; 32]>,
    tools: [u8; 32],
    depth: usize,
}

fn digest(value: &Value) -> [u8; 32] {
    Sha256::digest(value.to_string()).into()
}

#[derive(Clone, Copy)]
enum InputScope {
    Request,
    Tools,
    Tool,
    Function,
    Data,
}

fn contains_private(value: &mut Value, scope: InputScope) -> bool {
    use InputScope::{Data, Function, Request, Tool, Tools};
    match value {
        Value::Object(object) => {
            // Client-only bookkeeping is outside the request projection.
            object.retain(|key, _| !key.starts_with("_astra_"));
            object.iter_mut().any(|(key, child)| {
                let next = match (scope, key.as_str()) {
                    (Request, "tools") => Tools,
                    (Tool, "function") => Function,
                    // Parameter names describe the schema, not private message
                    // values. Credentials are still checked on the whole request.
                    (Function, "parameters") if child.is_object() => return false,
                    (
                        _,
                        "reasoning" | "reasoning_content" | "thinking" | "encrypted_content"
                        | "internal" | "metadata" | "provider_metadata" | "signature",
                    ) => return true,
                    _ if key.starts_with("_astra") => return true,
                    _ => Data,
                };
                contains_private(child, next)
            })
        }
        Value::Array(items) => {
            let item_scope = if matches!(scope, Tools) { Tool } else { Data };
            items.iter_mut().any(|item| {
                matches!(
                    item["type"].as_str(),
                    Some("reasoning" | "thinking" | "redacted_thinking")
                ) || contains_private(item, item_scope)
            })
        }
        _ => false,
    }
}

impl TurnEventBuffer {
    /// The caller must also have explicit model input consent. Ordinary
    /// body capture alone cannot activate the request projection.
    pub fn trace_bodies_enabled(&self) -> bool {
        !self.scope_rejected
            && self
                .trace_ingestion
                .as_ref()
                .is_some_and(|(_, _, _, sender)| sender.trace_bodies())
    }

    pub fn capture_model_input(&mut self, run: &str, event: &str, mut request: Value) -> TraceBody {
        if !self.trace_bodies_enabled() || run.is_empty() || event.is_empty() {
            return TraceBody::of(TraceBodyStatus::Disabled, None);
        }
        if !request["tools"].is_array() {
            return TraceBody::of(TraceBodyStatus::NotCaptured, None);
        }
        if contains_private(&mut request, InputScope::Request)
            || redact_credentials_in_json_with_embedded_json(&mut request) > 0
        {
            self.input_prefix = Prefix::default();
            return TraceBody::of(TraceBodyStatus::Redacted, None);
        }
        let Some(messages) = request["messages"].as_array() else {
            return TraceBody::of(TraceBodyStatus::NotCaptured, None);
        };
        let hashes = messages.iter().map(digest).collect::<Vec<_>>();
        let tools = digest(&request["tools"]);
        let prev = &self.input_prefix;
        let reuse = prev.run == run && prev.event != event && prev.depth < MAX_CHAIN;
        let prefix = if reuse {
            hashes
                .iter()
                .zip(&prev.messages)
                .take_while(|(a, b)| a == b)
                .count()
        } else {
            0
        };
        let same_tools = reuse && tools == prev.tools;
        let reference = prefix > 0 || same_tools;
        let encoded = serde_json::to_vec(&request).expect("JSON request");
        let bytes = Some(encoded.len() as u64);
        let hash = format!("{:x}", Sha256::digest(&encoded));
        if let Some(items) = request["messages"].as_array_mut() {
            items.drain(..prefix);
        }
        if same_tools {
            request["tools"] = Value::Null;
        }
        drop(encoded);
        let mut delta = json!({
            "projection":"pre_client_v1", "parent": reference.then_some(&prev.event),
            "prefix":prefix, "sha256":hash
        });
        delta["request"] = request;
        let delta = delta.to_string();
        if delta.len() > TRACE_BODY_MAX_BYTES {
            self.input_prefix = Prefix::default();
            return TraceBody::of(TraceBodyStatus::Truncated, bytes);
        }
        self.input_prefix = Prefix {
            run: run.into(),
            event: event.into(),
            messages: hashes,
            tools,
            depth: if reference { prev.depth + 1 } else { 1 },
        };
        TraceBody {
            text: Some(delta),
            status: TraceBodyStatus::Available,
            bytes,
        }
    }
}

/// Return a single explicit state for malformed, missing, expired or
/// inconsistent references. Do not reveal whether a withheld parent exists.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ModelInputError {
    InvalidReference,
}

/// Reconstruct only from records already authorized for one owner/session/Run.
pub fn reconstruct_model_input(
    event: &str,
    records: &std::collections::HashMap<String, String>,
) -> Result<Value, ModelInputError> {
    resolve_input(event, records).ok_or(ModelInputError::InvalidReference)
}

fn resolve_input(
    event: &str,
    records: &std::collections::HashMap<String, String>,
) -> Option<Value> {
    let mut id = event.to_owned();
    let mut chain = Vec::new();
    loop {
        if chain.len() >= MAX_CHAIN {
            return None;
        }
        let raw = records.get(&id)?;
        if raw.len() > TRACE_BODY_MAX_BYTES {
            return None;
        }
        let delta: Value = serde_json::from_str(raw).ok()?;
        if delta["projection"] != "pre_client_v1" {
            return None;
        }
        let parent = delta.get("parent")?.clone();
        chain.push(delta);
        if parent.is_null() {
            break;
        }
        id = parent.as_str()?.to_owned();
    }
    let mut input = Value::Null;
    for mut delta in chain.into_iter().rev() {
        let prefix = usize::try_from(delta["prefix"].as_u64()?).ok()?;
        let mut next = delta.get_mut("request")?.take();
        next.get("messages")?.as_array()?;
        let tools = next.get("tools")?;
        if !tools.is_null() && !tools.is_array() {
            return None;
        }
        if prefix > 0 {
            let mut prior = input.get_mut("messages")?.take();
            let prior = prior.as_array_mut()?;
            if prefix > prior.len() {
                return None;
            }
            prior.truncate(prefix);
            prior.append(next["messages"].as_array_mut()?);
            next["messages"] = Value::Array(std::mem::take(prior));
        }
        if next["tools"].is_null() {
            next["tools"] = input.get_mut("tools")?.take();
        }
        if format!("{:x}", Sha256::digest(next.to_string().as_bytes())) != delta["sha256"] {
            return None;
        }
        input = next;
    }
    Some(input)
}
