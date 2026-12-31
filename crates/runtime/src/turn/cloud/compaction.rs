use crate::prompts::{CompactConfig, CompactionTier};
use crate::turn::agentic_loop::host::{VolatileInjection, VolatileKind};
use astra_turn_core::compression_types::{
    CompressionResult, DUPLICATE_OUTPUT_CALL_ID_FIELD, TokenBudget, artifact_result_matches_body,
    calls_have_same_identity, duplicate_output_notice, duplicate_output_reference,
    duplicate_output_referenced_targets as referenced_tool_results, duplicate_output_targets,
    matching_result_attribution, unique_tool_observations,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{HashMap, HashSet, VecDeque};

pub(crate) struct PrefixSummaryCompaction {
    pub messages: Vec<Value>,
    pub tokens_before: u64,
    pub tokens_after: u64,
    pub messages_removed: usize,
}

impl PrefixSummaryCompaction {
    pub fn tokens_freed(&self) -> u64 {
        self.tokens_before - self.tokens_after
    }
}

/// Replace completed history with a model-generated summary while retaining
/// user intent, runtime authority, and the current tool continuation. Unlike
/// mechanical pruning, a summary can replace whole completed provider rounds.
pub(crate) fn prepare_conversation_summary(
    messages: &[Value],
    spill_count: usize,
    summary: Value,
    schema_tokens: usize,
    max_tokens: u64,
    system_prompt_tokens: Option<usize>,
    sent_prefix: Option<usize>,
) -> Option<(PrefixSummaryCompaction, Option<usize>)> {
    let keep = summary_keep_mask(messages, spill_count, SummaryCoverage::Semantic)?;
    let summary = astra_turn_core::cloud::answered_history::PreparedSummary::semantic(
        &messages[..spill_count],
        &keep[..spill_count],
        summary,
    );
    prepare_retained_summary(
        messages,
        &keep,
        summary,
        schema_tokens,
        max_tokens,
        system_prompt_tokens,
        sent_prefix,
    )
}

/// Install a mechanical preview without interpreting its historical text as notes.
pub(crate) fn prepare_mechanical_summary(
    messages: &[Value],
    keep: &[bool],
    summary: Value,
    schema_tokens: usize,
    max_tokens: u64,
    system_prompt_tokens: Option<usize>,
    sent_prefix: Option<usize>,
) -> Option<(PrefixSummaryCompaction, Option<usize>)> {
    let summary = astra_turn_core::cloud::answered_history::PreparedSummary::mechanical(summary);
    prepare_retained_summary(
        messages,
        keep,
        summary,
        schema_tokens,
        max_tokens,
        system_prompt_tokens,
        sent_prefix,
    )
}

/// The caller must persist the exact source before installing this candidate.
pub(crate) fn prepare_archive_summary(
    state: &crate::turn::agentic_loop::host::AgenticLoopState,
    keep: &[bool],
    summary: Value,
) -> Option<(PrefixSummaryCompaction, Option<usize>)> {
    prepare_mechanical_summary(
        &state.messages,
        keep,
        summary,
        state.pinned_tool_schema_tokens as usize,
        state.max_turn_input_tokens,
        crate::prompts::measured_prompt_tokens_from_manifest(
            state.last_llm_context_manifest_trace.as_ref(),
        ),
        state.last_request_message_count,
    )
}

pub(super) fn prepare_retained_summary(
    messages: &[Value],
    keep: &[bool],
    summary: astra_turn_core::cloud::answered_history::PreparedSummary,
    schema_tokens: usize,
    max_tokens: u64,
    system_prompt_tokens: Option<usize>,
    sent_prefix: Option<usize>,
) -> Option<(PrefixSummaryCompaction, Option<usize>)> {
    let first_removed = keep.iter().position(|keep| !keep)?;
    let mut compacted = Vec::with_capacity(messages.len());
    let mapped_prefix = sent_prefix.map(|prefix| {
        keep.iter().take(prefix).filter(|&&kept| kept).count() + usize::from(first_removed < prefix)
    });
    compacted.extend(
        messages
            .iter()
            .zip(keep)
            .filter(|(_, kept)| **kept)
            .map(|(message, _)| message.clone()),
    );
    astra_turn_core::cloud::answered_history::attach_answers(
        messages,
        keep,
        summary,
        &mut compacted,
        first_removed,
        (max_tokens as usize) / 16,
        crate::prompts::estimate_message_batch_tokens,
    );
    astra_turn_types::validate_canonical_tool_pairing(&compacted).ok()?;
    let estimate = |history: &[Value]| {
        crate::turn::agentic_loop::lifecycle::estimate_context_pressure_with_system_prompt_tokens(
            history,
            schema_tokens,
            max_tokens,
            system_prompt_tokens,
        )
        .1
    };
    let tokens_before = estimate(messages);
    let tokens_after = estimate(&compacted);
    (tokens_after < tokens_before).then(|| {
        (
            PrefixSummaryCompaction {
                messages_removed: messages.len() - compacted.len(),
                messages: compacted,
                tokens_before,
                tokens_after,
            },
            mapped_prefix,
        )
    })
}

/// Return the retention mask used by both summary construction and spill
/// preflight.  The mask is derived from semantic messages, but the eventual
/// rewrite still retains the original wire messages so provider continuation
/// metadata is never copied into the summary input or reconstructed by guess.
pub(crate) fn summary_keep_mask(
    messages: &[Value],
    spill_count: usize,
    coverage: SummaryCoverage,
) -> Option<Vec<bool>> {
    if spill_count == 0 || spill_count > messages.len() {
        return None;
    }
    use astra_core::model_wire::responses::{CONTINUATION_KEY, without_continuation};
    // Most histories can be analyzed in place without copying tool bodies.
    let stripped;
    let semantic = if messages.iter().any(|m| m.get(CONTINUATION_KEY).is_some()) {
        stripped = messages
            .iter()
            .map(without_continuation)
            .collect::<Vec<_>>();
        stripped.as_slice()
    } else {
        messages
    };
    let authority = authority_retention(semantic, None, None, true)?;
    let mut keep: Vec<_> = messages
        .iter()
        .enumerate()
        .map(|(index, message)| {
            index >= spill_count
                || astra_turn_types::is_human_user_message(message)
                || (message.get("role").and_then(Value::as_str) == Some("system")
                    && astra_turn_core::cloud::history_summary::history_summary_text(message)
                        .is_none()
                    && !astra_turn_types::is_runtime_owned_message(message))
                || (astra_turn_types::is_runtime_owned_message(message)
                    && astra_turn_types::runtime_message_delivery(message)
                        != Some(
                            astra_turn_types::RuntimeMessageDelivery::AppendOnlyRequiredContext,
                        ))
                || authority.protected[index]
        })
        .collect();
    if let Some(index) = unobserved_tool_result(semantic, coverage) {
        keep[index] = true;
    }
    close_retained_dependencies(semantic, &mut keep);
    (authority_retention(semantic, Some(&keep), None, true)?.active == authority.active)
        .then_some(keep)
}

/// Only the exact archive path requires a readable source before installing
/// the rewrite. A semantic summary can succeed even when archiving fails.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum SummaryCoverage {
    Semantic,
    ExactArchive,
}

/// A message-count preference must not pin an oversized completed tool batch.
/// The shared retention mask still protects active work and dependencies.
pub(crate) fn budgeted_summary_tail(
    messages: &[Value],
    input_budget: u64,
    preferred: usize,
    pending: &[VolatileInjection],
    coverage: SummaryCoverage,
) -> usize {
    // Zero means the model did not declare an input limit.
    let mut remaining = if input_budget == 0 {
        u64::MAX
    } else {
        input_budget / 4
    };
    let mut keep_recent = 0;
    for (index, message) in messages.iter().rev().enumerate() {
        let cost = crate::prompts::estimate_message_batch_tokens(std::slice::from_ref(message));
        let Some(rest) = remaining.checked_sub(cost as u64) else {
            break;
        };
        remaining = rest;
        if astra_turn_types::tool_result_count(message) == 0 {
            keep_recent = index + 1;
            if keep_recent >= preferred {
                break;
            }
        }
    }
    keep_recent.max(required_summary_tail(messages, pending, coverage))
}

/// Volatile retry controls are leased separately from history. A failed
/// dispatch restores the lease, so even a reply larger than the entire tail
/// budget must remain available verbatim on the next request. Count from the
/// end of the actual projection, including any intervening guidance.
pub(crate) fn required_summary_tail(
    messages: &[Value],
    pending: &[VolatileInjection],
    coverage: SummaryCoverage,
) -> usize {
    let needs_reply = pending.iter().any(|entry| match entry.kind {
        VolatileKind::CanonicalWorkEstablishmentRetry => true,
        VolatileKind::OutputCapContinuation => !match &entry.payload {
            Value::String(encoded) => is_textless_output_cap(encoded),
            facts => textless_output_cap_facts(facts),
        },
        _ => false,
    });
    if needs_reply {
        let reply = messages.iter().rposition(|message| {
            message["role"] == "assistant" && !astra_turn_types::is_runtime_owned_message(message)
        });
        // A malformed retry without a replay target cannot authorize a rewrite.
        return messages.len() - reply.unwrap_or(0);
    }
    // Pair adjustment expands this boundary to the start of the whole batch.
    unobserved_tool_result(messages, coverage).map_or(0, |index| messages.len() - index)
}

fn textless_output_cap_facts(facts: &Value) -> bool {
    facts["schema"] == "output_cap_continuation.v1" && facts["has_partial_response"] == false
}

fn is_textless_output_cap(payload: &str) -> bool {
    serde_json::from_str::<Value>(payload).is_ok_and(|facts| textless_output_cap_facts(&facts))
}

/// Skip work unless new evidence can move and the removable messages alone
/// can pay for the replacement. Its actual size is checked again at install.
pub(crate) fn summary_spill_count(
    messages: &[Value],
    preferred_keep: usize,
    minimum_cost: impl FnOnce(usize) -> usize,
) -> usize {
    summary_spill(
        messages,
        preferred_keep,
        SummaryCoverage::Semantic,
        minimum_cost,
    )
    .map_or(0, |(count, _)| count)
}

pub(crate) fn summary_spill(
    messages: &[Value],
    preferred_keep: usize,
    coverage: SummaryCoverage,
    minimum_cost: impl FnOnce(usize) -> usize,
) -> Option<(usize, Vec<bool>)> {
    let requested = messages.len().saturating_sub(preferred_keep);
    let count = adjust_spill_boundary_for_tool_pairs(messages, requested);
    let keep = summary_keep_mask(messages, count, coverage)?;
    let minimum = minimum_cost(count);
    let mut removable = 0usize;
    let mut new_evidence = false;
    for (message, retained) in messages[..count].iter().zip(&keep) {
        if *retained {
            continue;
        }
        new_evidence |=
            astra_turn_core::cloud::history_summary::history_summary_text(message).is_none();
        if minimum > 0 && removable <= minimum {
            removable = removable.saturating_add(crate::prompts::estimate_message_batch_tokens(
                std::slice::from_ref(message),
            ));
        }
        if new_evidence && (minimum == 0 || removable > minimum) {
            return Some((count, keep));
        }
    }
    None
}

pub(crate) fn conversation_summary_message(count: usize, summary: &str) -> Value {
    astra_turn_core::cloud::history_summary::history_summary_message(format!(
        "[Conversation compacted — {count} messages summarized]\n\n{summary}"
    ))
}

pub(crate) fn adjust_spill_boundary_for_tool_pairs(
    messages: &[serde_json::Value],
    mut spill_count: usize,
) -> usize {
    let is_tool_role = |m: &serde_json::Value| -> bool {
        let role = m.get("role").and_then(|r| r.as_str());
        // OpenAI-shape: role is "tool"; Anthropic-shape: role is "tool_result".
        if matches!(role, Some("tool") | Some("tool_result")) {
            return true;
        }
        // Anthropic tool-result messages arrive as role="user" with a content
        // array containing {type:"tool_result"} blocks.  The current-role check
        // above misses these, which would leave an orphaned tool_use assistant
        // message in the retained window.
        if role == Some("user") {
            if let Some(arr) = m.get("content").and_then(|c| c.as_array()) {
                return arr
                    .iter()
                    .any(|b| b.get("type").and_then(|t| t.as_str()) == Some("tool_result"));
            }
        }
        false
    };
    let has_tool_calls = |m: &serde_json::Value| -> bool {
        if m.get("role").and_then(|r| r.as_str()) != Some("assistant") {
            return false;
        }
        // OpenAI-shape: top-level `tool_calls` array.
        if m.get("tool_calls")
            .and_then(|t| t.as_array())
            .map(|a| !a.is_empty())
            .unwrap_or(false)
        {
            return true;
        }
        // Anthropic-shape: `content` is an array with `tool_use` blocks.
        if let Some(arr) = m.get("content").and_then(|c| c.as_array()) {
            return arr
                .iter()
                .any(|b| b.get("type").and_then(|t| t.as_str()) == Some("tool_use"));
        }
        false
    };

    // Shared ID spans cover non-adjacent/multiple/crossing tool calls. Retain
    // the existing conservative adjacency fallback for malformed missing IDs.
    spill_count = spill_count.min(messages.len());
    let spans = tool_pair_spans(messages);
    while spill_count > 0 {
        if let Some(&(start, _)) = spans
            .iter()
            .find(|&&(start, end)| start < spill_count && spill_count <= end)
        {
            spill_count = start;
            continue;
        }
        let last_spilled = &messages[spill_count - 1];
        let first_retained = messages.get(spill_count);
        let retained_starts_with_tool = first_retained.map(is_tool_role).unwrap_or(false);
        let last_is_pending_assistant = has_tool_calls(last_spilled);
        if !retained_starts_with_tool && !last_is_pending_assistant {
            break;
        }
        spill_count -= 1;
    }
    spill_count
}

pub(crate) fn build_spill_summary(messages: &[serde_json::Value], keep: &[bool]) -> String {
    const OBSERVATIONS: &str = "[Spill observations]\n";
    let represented_answers =
        astra_turn_core::cloud::answered_history::paired_answers(messages, keep)
            .into_iter()
            .flatten()
            .collect::<HashSet<_>>();
    let mut historical_summaries = Vec::new();
    let mut tool_counts = std::collections::BTreeMap::<String, usize>::new();
    let mut file_operation_targets = Vec::new();
    let mut assistant_updates = VecDeque::with_capacity(5);

    // Bound the copy itself, not just the rendered preview. Provider-private
    // reasoning and tool blocks must not enter the assistant's visible update.
    let content_text = |v: &Value| -> Option<String> {
        if let Some(s) = v.as_str() {
            return Some(s.chars().take(200).collect());
        }
        let mut out = String::new();
        let mut remaining = 200;
        for block in v.as_array()? {
            if block["type"] == "text"
                && let Some(text) = block["text"].as_str()
            {
                if !out.is_empty() {
                    out.push('\n');
                    remaining -= 1;
                }
                for ch in text.chars().take(remaining) {
                    out.push(ch);
                    remaining -= 1;
                }
                if remaining == 0 {
                    break;
                }
            }
        }
        Some(out)
    };

    // Record a mutation target as an unverified operation. Paths from
    // read/search tools are deliberately not persisted into the prompt-facing
    // spill summary: failed exploratory reads often contain stale or deleted
    // paths, and promoting those into a system summary makes the next turn
    // treat them as current workspace facts.
    let mut record_tool = |name: &str, args: &Value| {
        *tool_counts.entry(name.to_owned()).or_default() += 1;
        if file_operation_targets.len() == 20
            || !matches!(name, "str_replace" | "write_file" | "multi_edit")
        {
            return;
        }
        // Only the path is needed, even for a multi-megabyte write payload.
        #[derive(Deserialize)]
        struct Target {
            path: String,
        }
        let path = match args.as_str() {
            Some(text) => serde_json::from_str::<Target>(text).ok().map(|t| t.path),
            None => args["path"].as_str().map(str::to_owned),
        };
        if let Some(path) = path
            && !file_operation_targets.contains(&path)
        {
            file_operation_targets.push(path);
        }
    };

    for (index, msg) in messages.iter().enumerate() {
        if astra_turn_types::is_runtime_owned_message(msg) {
            continue;
        }
        if let Some(summary) = astra_turn_core::cloud::history_summary::history_summary_text(msg) {
            // Preserve the semantic guide, not a new copy of every mechanical
            // preview. Older observations remain reachable via the snapshot.
            let guide = summary
                .strip_prefix("[Context compressed — ")
                .and_then(|rest| rest.split_once(" earlier messages]\n\n"))
                .and_then(|(_, body)| body.split_once(OBSERVATIONS))
                .map_or(summary, |(guide, _)| guide.trim_end());
            if !guide.is_empty() {
                historical_summaries.push(guide);
            }
            continue;
        }
        // summary_keep_mask already retains *every* human input verbatim.
        // Replaying the oldest requests here can override later corrections.
        if msg["role"] != "assistant" || represented_answers.contains(&index) {
            continue;
        }
        if let Some(tool_calls) = msg.get("tool_calls").and_then(Value::as_array) {
            for tc in tool_calls {
                let function = &tc["function"];
                let name = function["name"].as_str().unwrap_or("?");
                record_tool(name, &function["arguments"]);
            }
        }
        if let Some(arr) = msg["content"].as_array() {
            for block in arr {
                if block["type"] == "tool_use" {
                    record_tool(block["name"].as_str().unwrap_or("?"), &block["input"]);
                }
            }
        }
        if let Some(text) = content_text(&msg["content"])
            && !text.trim().is_empty()
        {
            if assistant_updates.len() == 5 {
                assistant_updates.pop_front();
            }
            assistant_updates.push_back(text);
        }
    }

    let mut summary = String::new();
    // The new source already contains earlier summaries. Bound the preview
    // across generations so repeated spills cannot nest the entire transcript.
    const PRIOR_SUMMARY_BYTES: usize = 4096;
    for previous in historical_summaries {
        let remaining = PRIOR_SUMMARY_BYTES.saturating_sub(summary.len());
        if previous.len() > remaining {
            summary.push_str(&previous[..previous.floor_char_boundary(remaining)]);
            summary.push_str("… [earlier summary continues in source]\n\n");
            break;
        }
        summary.push_str(previous);
        summary.push_str("\n\n");
    }

    summary.push_str(OBSERVATIONS);
    if !assistant_updates.is_empty() {
        summary.push_str("**Assistant updates:**\n");
        for update in assistant_updates {
            summary.push_str(&format!("- {update}\n"));
        }
        summary.push('\n');
    }

    if !file_operation_targets.is_empty() {
        summary.push_str("**File operation targets (outcomes unverified):**\n");
        for f in file_operation_targets.iter().take(20) {
            summary.push_str(&format!("- {f}\n"));
        }
        summary.push_str(
            "Verify each outcome with the original tool result or authorized artifact before assuming a file changed.\n\n",
        );
    }

    if !tool_counts.is_empty() {
        let calls: usize = tool_counts.values().sum();
        let mut sorted: Vec<_> = tool_counts.into_iter().collect();
        sorted.sort_by_key(|(_, count)| std::cmp::Reverse(*count));
        summary.push_str(&format!("**Tools used ({calls} calls):**\n"));
        for (tool, count) in sorted.iter().take(15) {
            if *count > 1 {
                summary.push_str(&format!("- {tool} ×{count}\n"));
            } else {
                summary.push_str(&format!("- {tool}\n"));
            }
        }
        summary.push('\n');
    }

    summary.push_str("Follow the retained user messages, including later corrections, over historical observations.");

    astra_turn_core::cloud_summary::history_preview(&summary)
}

// ---------------------------------------------------------------------------
// Shared mechanical operations. The ordered pipeline and request-budget
// policy select different candidates, but edit the same canonical Values here.
// ---------------------------------------------------------------------------

fn serialized_value_size(value: &impl Serialize) -> (usize, usize) {
    let site = astra_core::history_work::HistoryWorkSite::CompactionHistorySerialization;
    match serde_json::to_string(value) {
        Ok(encoded) => {
            if astra_core::history_work::instrumentation_enabled() {
                astra_core::history_work::record_operation(
                    site,
                    encoded.len().try_into().unwrap_or(u64::MAX),
                    1,
                    0,
                );
            }
            (encoded.chars().count(), encoded.len())
        }
        Err(error) => {
            astra_core::history_work::record_serialization_failure(site, &error);
            (1, 1)
        }
    }
}

fn message_tokens(message: &Value) -> u64 {
    crate::prompts::estimate_single_message_tokens(message)
        .saturating_add(crate::prompts::PER_MESSAGE_OVERHEAD) as u64
}

fn message_turn(message: &Value, index: usize) -> u32 {
    message
        .get("_round_index")
        .and_then(Value::as_u64)
        .and_then(|round| u32::try_from(round).ok())
        .unwrap_or((index / 2) as u32)
}

/// Compaction's task anchor is narrower than a provider user role: a tool
/// result, empty task or synthetic replacement cannot become the pivot.
fn is_plain_user_task(message: &Value) -> bool {
    astra_turn_types::is_human_user_message(message)
        && message.get("_synthetic").and_then(Value::as_bool) != Some(true)
        && message
            .get("tool_call_id")
            .and_then(Value::as_str)
            .is_none()
        && match message.get("content") {
            Some(Value::String(text)) => !text.trim().is_empty(),
            Some(Value::Array(blocks)) => !blocks
                .iter()
                .any(|block| block.get("type").and_then(Value::as_str) == Some("tool_result")),
            Some(Value::Null) | None => false,
            Some(_) => true,
        }
}

fn protected_head_end(messages: &[Value]) -> usize {
    let system_end = messages
        .iter()
        .take_while(|message| message.get("role").and_then(Value::as_str) == Some("system"))
        .count();
    messages[system_end..]
        .iter()
        .position(is_plain_user_task)
        .map_or(system_end, |index| system_end + index + 1)
}

/// Closed, disjoint invocation spans for both provider encodings. Merging
/// overlapping spans handles parallel calls, crossing results and ambiguous
/// repeated IDs conservatively, without repeatedly scanning the transcript.
fn tool_pair_spans(messages: &[Value]) -> Vec<(usize, usize)> {
    let mut spans: HashMap<&str, (usize, usize)> = HashMap::new();
    for (index, message) in messages.iter().enumerate() {
        fn record<'a>(spans: &mut HashMap<&'a str, (usize, usize)>, id: &'a str, index: usize) {
            if !id.is_empty() {
                spans
                    .entry(id)
                    .and_modify(|span| span.1 = index)
                    .or_insert((index, index));
            }
        }
        if message.get("role").and_then(Value::as_str) == Some("assistant") {
            for call in message
                .get("tool_calls")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
            {
                if let Some(id) = call.get("id").and_then(Value::as_str) {
                    record(&mut spans, id, index);
                }
            }
        }
        if let Some(id) = message.get("tool_call_id").and_then(Value::as_str) {
            record(&mut spans, id, index);
        }
        for block in message
            .get("content")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            let field = match block.get("type").and_then(Value::as_str) {
                Some("tool_use") => "id",
                Some("tool_result") => "tool_use_id",
                _ => continue,
            };
            if let Some(id) = block.get(field).and_then(Value::as_str) {
                record(&mut spans, id, index);
            }
        }
    }
    let mut spans: Vec<_> = spans
        .into_values()
        .filter(|(start, end)| start < end)
        .collect();
    spans.sort_unstable();
    let mut merged: Vec<(usize, usize)> = Vec::new();
    for (start, end) in spans {
        if let Some(last) = merged.last_mut()
            && start <= last.1
        {
            last.1 = last.1.max(end);
        } else {
            merged.push((start, end));
        }
    }
    merged
}

/// Invocation pairing is bidirectional; a dedup reference has a one-way
/// dependency on its retained evidence. Retaining evidence must not force all
/// obsolete references to survive. Each message and span is visited once.
fn close_retained_dependencies(messages: &[Value], keep: &mut [bool]) {
    let spans = tool_pair_spans(messages);
    let mut span_for_message = vec![None; messages.len()];
    for (span_index, &(start, end)) in spans.iter().enumerate() {
        span_for_message[start..=end].fill(Some(span_index));
    }
    let targets = duplicate_output_targets(messages);
    let mut retained_spans = vec![false; spans.len()];
    let mut queue: VecDeque<_> = keep
        .iter()
        .enumerate()
        .filter_map(|(index, retained)| retained.then_some(index))
        .collect();
    while let Some(index) = queue.pop_front() {
        if let Some(span_index) = span_for_message[index]
            && !retained_spans[span_index]
        {
            retained_spans[span_index] = true;
            let (start, end) = spans[span_index];
            for (member, retained) in keep.iter_mut().enumerate().take(end + 1).skip(start) {
                if !*retained {
                    *retained = true;
                    queue.push_back(member);
                }
            }
        }
        if let Some(target) = targets[index]
            && !keep[target]
        {
            keep[target] = true;
            queue.push_back(target);
        }
    }
}

/// Keep an unobserved tool batch paired until the next model response.
/// Individual result bodies remain eligible for normal bounded compaction.
fn unobserved_tool_result(messages: &[Value], coverage: SummaryCoverage) -> Option<usize> {
    use astra_turn_types::ObjectiveRelation;

    for (index, message) in messages.iter().enumerate().rev() {
        if message["role"] == "assistant" && !astra_turn_types::is_runtime_owned_message(message) {
            break;
        }
        // Only the admitted opening can start a different Run; even a
        // replacement instruction delivered as guidance is not an observation.
        // A correction can still depend on the interrupted batch. When the
        // asynchronous judge has not resolved the opening, require an exact
        // recovery link before moving that evidence out of live history.
        if astra_turn_types::run_user_input_provenance(message).is_some_and(|input| input.opening) {
            let relation = match astra_turn_types::user_turn_semantics(message) {
                Ok(Some(semantics)) => semantics.objective_relation,
                Ok(None) => ObjectiveRelation::Unknown,
                Err(_) => continue,
            };
            if relation == ObjectiveRelation::Replace
                || (relation == ObjectiveRelation::Unknown
                    && coverage == SummaryCoverage::ExactArchive)
            {
                break;
            }
        }
        if message["role"] == "tool_result" || astra_turn_types::tool_result_count(message) > 0 {
            return Some(index);
        }
    }
    None
}

/// Identify the active frames and the messages they depend on without making
/// the entire current turn immutable. This is derived from the original
/// history for each rewrite; it is not persisted or used as execution state.
struct AuthorityRetention {
    active: Vec<bool>,
    protected: Vec<bool>,
}

fn authority_retention(
    messages: &[Value],
    keep: Option<&[bool]>,
    protect: Option<&dyn Fn(&[Value]) -> Vec<bool>>,
    require_human_anchor: bool,
) -> Option<AuthorityRetention> {
    let additional = protect.map(|select| select(messages));
    if additional
        .as_ref()
        .is_some_and(|mask| mask.len() != messages.len())
    {
        return None;
    }
    let retained = |index: usize| keep.is_none_or(|mask| mask[index]);
    let human = messages
        .iter()
        .enumerate()
        .rfind(|(index, message)| {
            retained(*index) && astra_turn_types::is_human_user_message(message)
        })
        .map(|(index, _)| index);
    let mut plan = AuthorityRetention {
        active: astra_turn_types::active_append_only_authority_mask(messages, keep)?,
        protected: vec![false; messages.len()],
    };
    let mut reasoning_needs_anchor = false;
    for (index, message) in messages.iter().enumerate().rev() {
        if !retained(index) {
            continue;
        }
        if additional.as_ref().is_some_and(|mask| mask[index]) {
            plan.protected[index] = true;
        }
        if astra_core::model_wire::responses::has_reasoning_continuation(message) {
            plan.protected[index] = true;
            reasoning_needs_anchor = true;
        } else if reasoning_needs_anchor && astra_turn_types::is_human_user_message(message) {
            plan.protected[index] = true;
            reasoning_needs_anchor = false;
        }
        if human.is_none_or(|anchor| index > anchor)
            && message["role"] == "assistant"
            && message
                .get(astra_turn_core::prompt_facing::INCOMPLETE_TOOL_GROUP_FIELD)
                .is_some()
        {
            plan.protected[index] = true;
        }
        let delivery = astra_turn_types::runtime_message_delivery(message);
        if astra_turn_types::is_runtime_owned_message(message) && delivery.is_none() {
            return None;
        }
        if delivery == Some(astra_turn_types::RuntimeMessageDelivery::AppendOnlyRequiredContext) {
            let frame =
                astra_turn_types::parse_append_only_runtime_authority_frame(message).ok()?;
            let kind = frame.kind.as_str();
            if plan.active[index] {
                match human.filter(|anchor| *anchor < index) {
                    Some(anchor) => plan.protected[anchor] = true,
                    None if require_human_anchor => return None,
                    None => {}
                }
                plan.protected[index] = true;
                // Only a typed textless cap can have no preceding assistant.
                // Older continuation frames still require their entire pair.
                if kind == "output_cap_continuation" && is_textless_output_cap(&frame.payload) {
                    continue;
                }
                if matches!(
                    kind,
                    "output_cap_continuation" | "canonical_work_establishment_retry"
                ) {
                    // A retry can be staged after other runtime frames when
                    // a failed request switches providers. Those frames do
                    // not change which assistant response the retry governs.
                    let previous = (0..index).rev().find(|previous| {
                        astra_turn_types::runtime_message_delivery(&messages[*previous])
                            != Some(
                                astra_turn_types::RuntimeMessageDelivery::AppendOnlyRequiredContext,
                            )
                    })?;
                    if !retained(previous) || messages[previous]["role"] != "assistant" {
                        return None;
                    }
                    plan.protected[previous] = true;
                }
            }
        }
    }
    if reasoning_needs_anchor && require_human_anchor {
        return None;
    }
    if plan.protected.iter().any(|protected| *protected) {
        close_retained_dependencies(messages, &mut plan.protected);
    }
    Some(plan)
}

fn tool_text_parts(message: &Value) -> Vec<(Option<usize>, &str)> {
    match message.get("content") {
        Some(Value::String(text)) => vec![(None, text)],
        Some(Value::Array(blocks)) => blocks
            .iter()
            .enumerate()
            .filter_map(|(index, block)| {
                (block.get("type").and_then(Value::as_str) == Some("text"))
                    .then(|| {
                        block
                            .get("text")
                            .and_then(Value::as_str)
                            .map(|text| (Some(index), text))
                    })
                    .flatten()
            })
            .collect(),
        _ => Vec::new(),
    }
}

fn is_recoverable_tool_result(message: &Value) -> bool {
    astra_turn_core::tool_result_storage::tool_result_artifact_descriptor(message).is_some()
        || tool_text_parts(message).iter().any(|(_, text)| {
            astra_turn_core::tool_result_storage::parse_tool_result_artifact_projection(text)
                .is_some()
        })
}

#[derive(Default)]
struct TruncationProgress {
    tokens_freed: u64,
}

/// Only text is replaced. Even exhausted text blocks retain their place and
/// opaque metadata; image/document/reasoning blocks are never flattened.
/// Ordered policy retains a byte limit, while the raw budget uses characters.
fn truncate_tool_text(
    message: &mut Value,
    keep_length: usize,
    suffix: &str,
    byte_limit: bool,
    synthetic: bool,
    duplicate_target: Option<&str>,
    wire_overhead: (usize, u64),
) -> TruncationProgress {
    let (wire_extra_bytes, wire_extra_tokens) = wire_overhead;
    // A validated duplicate may retain its own immutable descriptor while
    // referencing an identical full result. Ordinary truncation must never
    // replace a recoverable result or an existing evidence reference.
    if duplicate_output_reference(message).is_some()
        || (is_recoverable_tool_result(message)
            && (duplicate_target.is_none()
                || astra_turn_core::tool_result_storage::tool_result_artifact_descriptor(message)
                    .is_none()))
    {
        return TruncationProgress::default();
    }
    let parts = tool_text_parts(message);
    let length = |text: &str| {
        if byte_limit {
            text.len()
        } else {
            text.chars().count()
        }
    };
    if parts.iter().map(|(_, text)| length(text)).sum::<usize>() <= keep_length {
        return TruncationProgress::default();
    }
    let mut remaining = keep_length;
    let mut edits = Vec::with_capacity(parts.len());
    let mut suffix_index = 0;
    for (index, (block, text)) in parts.iter().enumerate() {
        let retained = if byte_limit {
            &text[..text.floor_char_boundary(remaining.min(text.len()))]
        } else {
            &text[..text
                .char_indices()
                .nth(remaining)
                .map_or(text.len(), |(index, _)| index)]
        };
        remaining = remaining.saturating_sub(length(retained));
        // A split multibyte character exhausts the ordered byte budget too.
        if retained.len() < text.len() {
            remaining = 0;
        }
        if !retained.is_empty() {
            suffix_index = index;
        }
        edits.push((*block, retained.to_owned()));
    }
    edits[suffix_index].1.push_str(suffix);
    let before_tokens = message_tokens(message);
    let before_size = serialized_value_size(message);
    let old_synthetic = if synthetic {
        message
            .as_object_mut()
            .expect("tool message object")
            .insert("_synthetic".into(), Value::Bool(true))
    } else {
        None
    };
    let old_duplicate_target = duplicate_target.map(|target| {
        message
            .as_object_mut()
            .expect("tool message object")
            .insert(
                DUPLICATE_OUTPUT_CALL_ID_FIELD.into(),
                Value::String(target.to_owned()),
            )
    });
    for (block, text) in &mut edits {
        let slot = match block {
            Some(index) => &mut message["content"][*index]["text"],
            None => &mut message["content"],
        };
        if let Value::String(original) = slot {
            std::mem::swap(original, text);
        }
    }
    let after_tokens = message_tokens(message);
    let after_size = serialized_value_size(message);
    if after_tokens.saturating_add(wire_extra_tokens) < before_tokens
        && (synthetic || after_size.0 < before_size.0)
        && after_size.1.saturating_add(wire_extra_bytes) < before_size.1
    {
        return TruncationProgress {
            tokens_freed: before_tokens - after_tokens - wire_extra_tokens,
        };
    }
    // Small bodies and marker overhead are genuine no-ops, including metadata.
    for (block, text) in edits {
        match block {
            Some(index) => message["content"][index]["text"] = Value::String(text),
            None => message["content"] = Value::String(text),
        }
    }
    if synthetic {
        let object = message.as_object_mut().expect("tool message object");
        if let Some(value) = old_synthetic {
            object.insert("_synthetic".into(), value);
        } else {
            object.remove("_synthetic");
        }
    }
    if let Some(previous) = old_duplicate_target {
        let object = message.as_object_mut().expect("tool message object");
        if let Some(value) = previous {
            object.insert(DUPLICATE_OUTPUT_CALL_ID_FIELD.into(), value);
        } else {
            object.remove(DUPLICATE_OUTPUT_CALL_ID_FIELD);
        }
    }
    TruncationProgress::default()
}

/// Account for both possible provider-visible IDs and an occurrence suffix.
/// The target's canonical ID remains the only stored dependency identity.
fn duplicate_notice_wire_overhead(target: &str, call: &Value, count: usize) -> (usize, u64) {
    let original = duplicate_output_notice(target);
    let provider =
        astra_turn_core::tool::args::shape::provider_tool_call_id(call).unwrap_or(target);
    let candidates =
        [target, provider].map(|id| duplicate_output_notice(&format!("{id}, occurrence {count}")));
    let encoded_len = |text: &str| {
        serde_json::to_string(text)
            .expect("a string is always JSON serializable")
            .len()
    };
    let bytes = candidates
        .iter()
        .map(|text| encoded_len(text))
        .max()
        .unwrap_or(0)
        .saturating_sub(encoded_len(&original));
    let tokens = candidates
        .iter()
        .map(|text| crate::prompts::estimate_str_tokens(text))
        .max()
        .unwrap_or(0)
        .saturating_sub(crate::prompts::estimate_str_tokens(&original));
    (bytes, tokens as u64)
}

#[allow(clippy::ptr_arg)] // Fixed engine stages share a mutable candidate-vector interface.
pub(crate) fn compact_duplicate_tool_outputs(messages: &mut Vec<Value>) -> CompressionResult {
    compact_duplicate_outputs(messages, false)
}

/// Project exact duplicates the same way before and after a budget change.
/// The first full observation remains the target even as new results arrive.
/// Skip the dependency and authority scans when no tool bodies repeat.
pub(crate) fn compact_duplicate_outputs_for_request(messages: &mut [Value]) {
    let mut seen = HashSet::new();
    if messages
        .iter()
        .filter(|message| message["role"] == "tool" && message["_synthetic"] != true)
        .filter_map(|message| message["content"].as_str())
        .any(|content| !seen.insert(content))
    {
        compact_duplicate_outputs(messages, true);
    }
}

fn compact_duplicate_outputs(messages: &mut [Value], request_local: bool) -> CompressionResult {
    // Request projection preserves the first full result and every call pair.
    // A later first human message must not change earlier result projections.
    let head_end = if request_local {
        0
    } else {
        protected_head_end(messages)
    };
    // The request view keeps all messages, so an anchorless frame can remain
    // protected without permitting an anchorless canonical history rewrite.
    let Some(authority) = authority_retention(messages, None, None, !request_local) else {
        return CompressionResult::default();
    };
    let referenced = referenced_tool_results(messages);
    let replacements = {
        let observations = unique_tool_observations(messages);
        let mut retained_by_key = HashMap::new();
        let mut verified_artifacts = HashMap::new();
        let mut valid_artifact_pairing = None;
        let mut replacements = Vec::new();
        for position in 0..messages.len() {
            let index = if request_local {
                position
            } else {
                messages.len() - position - 1
            };
            let message = &messages[index];
            let artifact =
                astra_turn_core::tool_result_storage::tool_result_artifact_descriptor(message);
            if message.get("role").and_then(Value::as_str) != Some("tool")
                || message.get("_synthetic").and_then(Value::as_bool) == Some(true)
                || (artifact.is_none() && is_recoverable_tool_result(message))
            {
                continue;
            }
            let Some(id) = message.get("tool_call_id").and_then(Value::as_str) else {
                continue;
            };
            let Some(&(result_index, call)) = observations.get(id) else {
                continue;
            };
            let Some(content) = message.get("content").and_then(Value::as_str) else {
                continue;
            };
            let Some(name) = call
                .get("function")
                .and_then(|function| function.get("name"))
                .and_then(Value::as_str)
            else {
                continue;
            };
            let Some(arguments) = call
                .get("function")
                .and_then(|function| function.get("arguments"))
                .and_then(Value::as_str)
            else {
                continue;
            };
            if result_index != index {
                continue;
            }
            let key = (name, arguments, content, artifact.is_some());
            if let Some(&target) = retained_by_key.get(&key) {
                let retained: &Value = &messages[target];
                let target_id = retained["tool_call_id"]
                    .as_str()
                    .expect("validated result id");
                let Some(&(_, retained_call)) = observations.get(target_id) else {
                    continue;
                };
                let calls_match = calls_have_same_identity(call, retained_call);
                if index >= head_end
                    && !authority.protected[index]
                    && !referenced[index]
                    && calls_match
                    && matching_result_attribution(message, retained)
                    && (artifact.is_none()
                        || (*valid_artifact_pairing.get_or_insert_with(|| {
                            astra_turn_types::validate_canonical_tool_pairing(messages).is_ok()
                        }) && *verified_artifacts
                            .entry(target)
                            .or_insert_with(|| artifact_result_matches_body(retained))))
                {
                    // An occurrence cannot exceed the number of messages up to
                    // its target. Unlike the full history length, this bound
                    // stays fixed when later turns are appended.
                    let (wire_extra_bytes, wire_extra_tokens) =
                        duplicate_notice_wire_overhead(target_id, retained_call, target + 1);
                    replacements.push((index, target, wire_extra_bytes, wire_extra_tokens));
                }
            } else {
                retained_by_key.insert(key, index);
            }
        }
        replacements
    };
    let mut result = CompressionResult::default();
    let mut count = 0;
    for (index, target, wire_extra_bytes, wire_extra_tokens) in replacements {
        let target_id = messages[target]["tool_call_id"]
            .as_str()
            .expect("validated result id")
            .to_owned();
        let stub = duplicate_output_notice(&target_id);
        // The typed evidence link and synthetic marker participate in the same
        // byte/token gain check as the replacement text.
        let freed = truncate_tool_text(
            &mut messages[index],
            0,
            &stub,
            false,
            true,
            Some(&target_id),
            (wire_extra_bytes, wire_extra_tokens),
        )
        .tokens_freed;
        if freed > 0 {
            count += 1;
            result.estimated_tokens_freed += freed;
            result
                .affected_turns
                .push(message_turn(&messages[index], index));
        }
    }
    result.affected_turns.sort_unstable();
    result.affected_turns.dedup();
    result.description = format!(
        "Compacted {count} identical tool outputs, freed ~{} tokens",
        result.estimated_tokens_freed
    );
    result
}

// Compaction Types
// ---------------------------------------------------------------------------

/// What triggered the compaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CompactTrigger {
    /// User requested manual compaction.
    Manual,
    /// Automatic compaction triggered by token budget pressure.
    Auto,
}

/// Metadata about a compaction event.
///
/// This remains out-of-band for diagnostics and analytics. It is not converted
/// into a synthetic prompt-history message.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompactBoundary {
    /// What triggered the compaction.
    pub trigger: CompactTrigger,
    /// Compaction tier used (determines aggressiveness).
    pub tier: CompactionTier,
    /// Estimated tokens before compaction.
    pub pre_tokens: usize,
    /// Number of messages before compaction.
    pub messages_before: usize,
    /// Number of messages after compaction.
    pub messages_after: usize,
    /// UUID of the last message before compaction (for linking).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_pre_compact_uuid: Option<String>,
    /// LLM-generated summary (Phase 2 feature).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    /// Discovered tools carried across compaction/replay boundaries.
    ///
    /// These names can be used by the tool surface layer to re-materialize
    /// schemas even if the current tool index no longer lists them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub discovered_tools: Vec<String>,
}

impl CompactBoundary {
    /// Create a new compaction boundary marker.
    pub fn new(trigger: CompactTrigger, tier: CompactionTier) -> Self {
        Self {
            trigger,
            tier,
            pre_tokens: 0,
            messages_before: 0,
            messages_after: 0,
            last_pre_compact_uuid: None,
            summary: None,
            discovered_tools: Vec::new(),
        }
    }

    /// Set pre-compaction metrics.
    pub fn with_pre_metrics(mut self, tokens: usize, message_count: usize) -> Self {
        self.pre_tokens = tokens;
        self.messages_before = message_count;
        self
    }

    /// Set post-compaction message count.
    pub fn with_post_count(mut self, message_count: usize) -> Self {
        self.messages_after = message_count;
        self
    }

    /// Set the last pre-compact message UUID for linking.
    pub fn with_last_uuid(mut self, uuid: impl Into<String>) -> Self {
        self.last_pre_compact_uuid = Some(uuid.into());
        self
    }

    /// Carry forward discovered tools across the compaction boundary.
    pub fn with_discovered_tools(mut self, tools: Vec<String>) -> Self {
        self.discovered_tools = tools;
        self
    }
}

/// Combine successive pressure rewrites into one boundary for the selected
/// request, keeping the original input and final output counts.
pub(crate) fn accumulate_compaction_boundary(
    accumulated: &mut Option<CompactBoundary>,
    next: CompactBoundary,
) {
    if let Some(first) = accumulated {
        first.messages_after = next.messages_after;
    } else {
        *accumulated = Some(next);
    }
}

/// Result of a compaction operation.
#[derive(Debug, Clone)]
pub struct CompactResult {
    /// Compacted messages.
    pub messages: Vec<Value>,
    /// Compaction boundary metadata (None if no compaction occurred).
    pub boundary: Option<CompactBoundary>,
    /// The tier that was applied.
    pub tier: CompactionTier,
    /// Fresh working-note lookup, independent of which notes survive binding.
    pub memory_lookup: astra_turn_core::context_assembly_trace::PromptMemoryLookup,
    /// Additional current-session working memories retrieved during
    /// compaction. These stay structured so callers can re-run the shared
    /// Memory binder and preserve identity, ranking, budgeting, and
    /// `CacheScope::None` placement.
    pub retrieved_memory_entries: Vec<astra_turn_core::context_sources::MemoryEntry>,
    /// Successful summary of this operation's input history. The loop owner
    /// may accept it with the bounded history through its canonical rewrite
    /// proof; until then it is only a request-local candidate.
    pub history_summary: Option<String>,
}

/// Accept a successful request summary as the next canonical working set.
/// The caller still owns the rewrite proof and durable commit. No cache or
/// second transcript is needed: future pressure estimates use this history.
pub(crate) fn prepare_request_summary(
    canonical: &[Value],
    source: &[Value],
    result: &CompactResult,
    summary: &str,
) -> Option<Vec<Value>> {
    use astra_turn_core::cloud::history_summary::history_summary_text;

    result.boundary.as_ref()?;
    let summary = astra_turn_core::cloud::compact_prompt::validated_structured_summary(summary)?;
    let is_frame = |message: &&Value| {
        astra_turn_types::runtime_message_delivery(message)
            == Some(astra_turn_types::RuntimeMessageDelivery::AppendOnlyRequiredContext)
    };
    let mut candidate = result.messages.clone();
    // Each new summary consumed the previous summaries as evidence (#1024).
    // Replace those generations instead of accumulating another summary lane.
    candidate.retain(|message| history_summary_text(message).is_none());
    candidate.insert(0, conversation_summary_message(source.len(), &summary));
    if crate::prompts::estimate_tokens(&candidate, 0, 0)
        >= crate::prompts::estimate_tokens(source, 0, 0)
    {
        return None;
    }
    if source != canonical {
        // The shared pipeline delegates history optimization to Memoria. Its
        // only history projection is removal of validated append-only frames
        // when switching provider placement. Never promote any other view to
        // canonical history, or guess message identity from content/role.
        if !canonical.iter().filter(|m| !is_frame(m)).eq(source.iter()) {
            return None;
        }
        if let Some(start) =
            astra_turn_types::active_append_only_authority_protected_suffix_start(canonical)
        {
            let suffix = &canonical[start..];
            let projected_len = suffix.iter().filter(|m| !is_frame(m)).count();
            let retained_start = candidate.len().checked_sub(projected_len)?;
            if !candidate[retained_start..]
                .iter()
                .eq(suffix.iter().filter(|m| !is_frame(m)))
            {
                return None;
            }
            candidate.truncate(retained_start);
            candidate.extend_from_slice(suffix);
        }
    }
    if let Some(start) =
        astra_turn_types::active_append_only_authority_protected_suffix_start(canonical)
        && !candidate.ends_with(&canonical[start..])
    {
        return None;
    }
    astra_turn_types::validate_canonical_tool_pairing(&candidate).ok()?;
    (source == canonical
        || crate::prompts::estimate_tokens(&candidate, 0, 0)
            < crate::prompts::estimate_tokens(canonical, 0, 0))
    .then_some(candidate)
}

/// Request-local mechanical reduction preserves tool dependencies and current authority.
pub(crate) fn compact_tiered_impl(
    messages: &[Value],
    budget_tokens: usize,
    tier: CompactionTier,
    protect: Option<&dyn Fn(&[Value]) -> Vec<bool>>,
) -> CompactResult {
    astra_core::history_work::record_serialized_value(
        astra_core::history_work::HistoryWorkSite::CompactionHistoryClone,
        messages,
    );
    let mut compacted = messages.to_vec();
    let over_budget = tier != CompactionTier::Normal
        && (budget_tokens == 0
            || crate::prompts::estimate_message_batch_tokens(messages) > budget_tokens);
    if over_budget && let Some(authority) = authority_retention(messages, None, protect, true) {
        compact_duplicate_outputs_for_request(&mut compacted);
        if authority
            .protected
            .iter()
            .enumerate()
            .any(|(index, keep)| *keep && compacted.get(index) != messages.get(index))
        {
            compacted = messages.to_vec();
        }
        // A later frame of the same typed kind supersedes an inactive control.
        // Expiry alone does not discard evidence, especially child outcomes
        // and mailbox messages whose instruction lifetime has ended.
        let mut keep = vec![true; compacted.len()];
        let mut later_kinds = std::collections::HashSet::new();
        for (index, message) in compacted.iter().enumerate().rev() {
            if astra_turn_types::runtime_message_delivery(message)
                != Some(astra_turn_types::RuntimeMessageDelivery::AppendOnlyRequiredContext)
            {
                continue;
            }
            let kind = astra_turn_types::runtime_authority_kind(message)
                .expect("authority retention validated the frame kind");
            if !authority.active[index]
                && !authority.protected[index]
                && !crate::turn::wire_assembly::is_semantic_input_authority_kind(kind)
                && later_kinds.contains(kind)
            {
                keep[index] = false;
            }
            later_kinds.insert(kind);
        }
        close_retained_dependencies(&compacted, &mut keep);
        if authority_retention(&compacted, Some(&keep), protect, true)
            .is_some_and(|retained| retained.active == authority.active)
        {
            let mut index = 0;
            compacted.retain(|_| {
                let retained = keep[index];
                index += 1;
                retained
            });
        }
    }
    let boundary = (over_budget && compacted != messages).then(|| {
        CompactBoundary::new(CompactTrigger::Auto, tier)
            .with_pre_metrics(0, messages.len())
            .with_post_count(compacted.len())
            .with_discovered_tools(extract_discovered_tools(messages))
    });
    CompactResult {
        messages: compacted,
        boundary,
        tier,
        memory_lookup: Default::default(),
        retrieved_memory_entries: Vec::new(),
        history_summary: None,
    }
}

fn extract_discovered_tools(messages: &[Value]) -> Vec<String> {
    let mut set = std::collections::BTreeSet::<String>::new();
    for m in messages {
        let tools = m
            .get("compact_metadata")
            .and_then(|cm| cm.get("discovered_tools"))
            .and_then(Value::as_array);
        if let Some(arr) = tools {
            for t in arr {
                if let Some(s) = t.as_str()
                    && !s.is_empty()
                {
                    set.insert(s.to_string());
                }
            }
        }
    }
    set.into_iter().collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use astra_turn_core::microcompact::{
        CompactStrategy, compact_tool_results_adaptive_with_persistence_protected_prefix,
    };
    use serde_json::json;
    use std::collections::HashSet;

    #[test]
    fn spill_keeps_user_text_that_starts_with_a_retired_memory_marker_verbatim_once() {
        let messages = [
            user("[session-memory:example] Please investigate this text"),
            assistant(&"long observation ".repeat(400)),
            user("[attention:correction] Only report the evidence"),
        ];
        let summary = build_spill_summary(&messages, &vec![true; messages.len()]);
        let (result, _) = prepare_conversation_summary(
            &messages,
            messages.len(),
            astra_turn_core::cloud::history_summary::history_summary_message(summary),
            0,
            32_768,
            None,
            None,
        )
        .unwrap();
        assert_eq!(result.messages[0], messages[0]);
        assert_eq!(result.messages[2], messages[2]);
        let rendered = serde_json::to_string(&result.messages).unwrap();
        assert_eq!(rendered.matches("Please investigate this text").count(), 1);
        assert_eq!(rendered.matches("Only report the evidence").count(), 1);
    }

    #[test]
    fn spill_summary_marks_mutation_targets_as_unverified() {
        let messages = vec![
            json!({
                "role": "assistant",
                "tool_calls": [{
                    "id": "failed-write",
                    "type": "function",
                    "function": {
                        "name": "write_file",
                        "arguments": "{\"path\":\"src/denied.rs\",\"content\":\"new\"}"
                    }
                }]
            }),
            json!({
                "role": "tool",
                "tool_call_id": "failed-write",
                "is_error": true,
                "content": "Error: permission denied"
            }),
            json!({
                "role": "assistant",
                "tool_calls": [{
                    "id": "successful-write",
                    "type": "function",
                    "function": {
                        "name": "write_file",
                        "arguments": "{\"path\":\"src/updated.rs\",\"content\":\"new\"}"
                    }
                }]
            }),
            json!({
                "role": "tool",
                "tool_call_id": "successful-write",
                "is_error": false,
                "content": "written"
            }),
        ];

        let summary = build_spill_summary(&messages, &vec![true; messages.len()]);
        assert!(summary.contains("src/updated.rs"), "{summary}");
        assert!(summary.contains("src/denied.rs"), "{summary}");
        assert!(summary.contains("**File operation targets (outcomes unverified):**"));
        assert!(!summary.contains("**Files modified:**"), "{summary}");
    }

    #[test]
    fn spill_summary_does_not_claim_mutation_without_a_result() {
        let messages = [json!({
            "role": "assistant",
            "tool_calls": [{
                "id": "unresolved-write",
                "type": "function",
                "function": {
                    "name": "str_replace",
                    "arguments": "{\"path\":\"src/unknown.rs\",\"old_str\":\"a\",\"new_str\":\"b\"}"
                }
            }]
        })];

        let summary = build_spill_summary(&messages, &vec![true; messages.len()]);
        assert!(summary.contains("src/unknown.rs"), "{summary}");
        assert!(summary.contains("- str_replace"), "{summary}");
        assert!(summary.contains("outcomes unverified"), "{summary}");
        assert!(summary.contains("original tool result"), "{summary}");
    }

    #[test]
    fn summary_spill_count_handles_short_history_with_large_tool_groups() {
        let mut messages = vec![user("complete the task")];
        for index in 0..4 {
            let id = format!("call-{index}");
            messages.push(json!({
                "role": "assistant",
                "tool_calls": [{
                    "id": id,
                    "type": "function",
                    "function": {"name": "read_file", "arguments": "{}"}
                }]
            }));
            messages.push(tool_with_id(
                &format!("call-{index}"),
                &"evidence ".repeat(2000),
            ));
        }

        // Nine messages are enough to safely remove a completed old pair. A
        // fixed minimum message/spill gate would incorrectly reject this.
        assert_eq!(summary_spill_count(&messages, 6, |_| 0), 3);
        assert_eq!(summary_spill_count(&messages, 8, |_| 0), 0);
    }

    #[test]
    fn summary_spill_count_skips_rewrapping_an_installed_summary() {
        let messages = vec![
            astra_turn_core::cloud::history_summary::history_summary_message(
                "prior accepted facts".into(),
            ),
            user("continue the current task"),
        ];

        assert_eq!(summary_spill_count(&messages, 1, |_| 0), 0);
    }

    #[test]
    fn request_summary_acceptance_rejects_unproven_or_unprofitable_rewrites() {
        let authority = crate::turn::wire_assembly::required_append_only_runtime_authority_message(
            "keep the current work read-only",
            crate::turn::wire_assembly::RuntimeAuthorityKind::ActiveWorkAttemptStart,
            astra_turn_types::RuntimeAuthorityLifetime::CurrentUserTurn,
        )
        .unwrap()
        .unwrap();
        let canonical = vec![
            json!({"role":"user", "content":"old task"}),
            json!({"role":"assistant", "content":"old evidence ".repeat(2000)}),
            json!({"role":"user", "content":"current task"}),
            authority.clone(),
        ];
        let mut source = canonical.clone();
        crate::turn::wire_assembly::rehome_append_only_runtime_authority(&mut source).unwrap();
        let summary = "### Primary Request\nContinue\n### Pending Tasks\nFinish\n### Current Work\nImplementation\n### Current State\nIn progress";
        let (candidate, _) = prepare_conversation_summary(
            &source,
            2,
            astra_turn_core::cloud::history_summary::history_summary_message(summary.into()),
            0,
            500,
            None,
            None,
        )
        .unwrap();
        let mut result = CompactResult {
            boundary: Some(CompactBoundary::new(
                CompactTrigger::Auto,
                CompactionTier::AggressivePrune,
            )),
            messages: candidate.messages,
            tier: CompactionTier::AggressivePrune,
            memory_lookup: Default::default(),
            retrieved_memory_entries: Vec::new(),
            history_summary: None,
        };
        result.history_summary = Some(summary.into());
        let prepare_request_summary =
            |canonical: &[Value], source: &[Value], result: &CompactResult| {
                self::prepare_request_summary(
                    canonical,
                    source,
                    result,
                    result.history_summary.as_deref()?,
                )
            };
        let accepted = prepare_request_summary(&canonical, &source, &result).unwrap();
        assert!(accepted.ends_with(&canonical[2..]));

        let mut stale_source = source.clone();
        stale_source[0]["content"] = json!("different task");
        assert!(prepare_request_summary(&canonical, &stale_source, &result).is_none());
        let mut lost_anchor = result.clone();
        lost_anchor.messages.pop();
        assert!(prepare_request_summary(&canonical, &source, &lost_anchor).is_none());
        let mut no_summary = result.clone();
        no_summary.history_summary = None;
        assert!(prepare_request_summary(&canonical, &source, &no_summary).is_none());
        no_summary.history_summary = Some("summary truncated before the required sections".into());
        assert!(prepare_request_summary(&canonical, &source, &no_summary).is_none());
        let mut no_op = result.clone();
        no_op.boundary = None;
        assert!(prepare_request_summary(&canonical, &source, &no_op).is_none());
        let mut no_savings = result.clone();
        no_savings.history_summary = Some(format!("{summary}{}", "summary overhead ".repeat(3000)));
        assert!(prepare_request_summary(&canonical, &source, &no_savings).is_none());
        let mut orphan = result.clone();
        orphan.messages.insert(
            0,
            json!({"role":"tool","tool_call_id":"missing","content":"orphan"}),
        );
        assert!(prepare_request_summary(&canonical, &source, &orphan).is_none());
        let mut lost_control = result;
        lost_control.messages.push(authority);
        lost_control.messages.last_mut().unwrap()["content"] = json!("changed control");
        assert!(prepare_request_summary(&canonical, &canonical, &lost_control).is_none());
    }

    fn tool(content: &str) -> Value {
        json!({"role": "tool", "content": content})
    }

    fn tool_with_id(call_id: &str, content: &str) -> Value {
        json!({
            "role": "tool",
            "tool_call_id": call_id,
            "content": content
        })
    }

    fn user(content: &str) -> Value {
        json!({"role": "user", "content": content})
    }
    fn assistant(content: &str) -> Value {
        json!({"role": "assistant", "content": content})
    }

    #[test]
    fn answered_history_survives_summary_resume_and_another_compaction() {
        use crate::turn::llm::model_origin::{compaction_input, public_summary_history};
        use crate::turn::wire_assembly::project_runtime_roles;
        use astra_turn_core::cloud::answered_history::ANSWERED;
        use astra_turn_core::prompt_facing::sanitize_canonical_continuation_messages_with_turn_semantics as restore;

        let mut history = vec![
            user("Which workshops?"),
            assistant("Two workshops."),
            user("List the events."),
            assistant(&"event details ".repeat(300)),
            user("How do I prepare for an exam?"),
        ];
        for (i, id) in [(0, "first-private-id"), (2, "second-private-id")] {
            astra_turn_types::mark_run_user_input(&mut history[i], id, true);
            let text = history[i + 1]["content"].as_str().unwrap().to_owned();
            astra_turn_core::cloud::answered_history::bind_final_answer(
                &mut history[i + 1],
                id,
                &format!("{text}\n"),
            );
        }
        let history = restore(history).unwrap();
        let (public, opening) =
            compaction_input(&history[..4], &[true, false, true, false]).unwrap();
        assert_eq!(
            opening,
            astra_turn_core::cloud_summary::SummaryOpeningStatus::Unpaired
        );
        assert!(
            public[3]["content"]
                .as_str()
                .unwrap()
                .starts_with("[Reply 3]")
        );
        assert!(
            !serde_json::to_string(&public)
                .unwrap()
                .contains("private-id")
        );
        assert_eq!(
            public_summary_history(&history).unwrap()[3]["content"],
            history[3]["content"]
        );
        let compact = |source: &[Value], text: &str| {
            let count = source.len() - 1;
            let (candidate, _) = prepare_conversation_summary(
                source,
                count,
                conversation_summary_message(count, text),
                0,
                32000,
                None,
                None,
            )
            .unwrap();
            assert!(candidate.tokens_after < candidate.tokens_before);
            restore(candidate.messages).unwrap()
        };
        let mut compacted = compact(
            &history,
            &model_summary("[Reply 3] Seven events including a conference."),
        );
        for pass in 0..2 {
            assert_eq!(compacted[0]["content"], history[0]["content"]);
            assert!(compacted[0].get(ANSWERED).is_some());
            let projected = project_runtime_roles(&compacted);
            let body = crate::turn::llm::client::build_provider_request_body(
                &compacted,
                &[],
                "test",
                "openai",
                None,
                None,
                false,
                &astra_turn_core::thinking_config::ThinkingConfig::Off,
            );
            assert_eq!(body["messages"], json!(projected));
            assert_eq!(projected.last(), history.last());
            assert!(!projected.iter().any(|m| m["role"] == "user"
                && (m["content"] == history[0]["content"]
                    || m["content"] == history[2]["content"])));
            let keep = vec![true; compacted.len()];
            for view in [projected, compaction_input(&compacted, &keep).unwrap().0] {
                assert!(
                    view.iter()
                        .filter(|message| {
                            message["content"]
                                .as_str()
                                .is_some_and(|text| text.contains("<conversation-history>"))
                        })
                        .all(|message| {
                            message["role"] == "assistant"
                                && astra_turn_core::cloud::history_summary::history_summary_text(
                                    message,
                                )
                                .is_none()
                        })
                );
                let text = serde_json::to_string(&view).unwrap();
                assert_eq!(text.matches("Which workshops?").count(), 1);
                assert_eq!(text.matches("List the events.").count(), 1);
                assert_eq!(text.matches("Seven events").count(), 1);
                assert!(text.contains("[Assistant Summary]"));
                assert!(text.contains("[Assistant]"));
                assert!(!text.contains("private-id") && !text.contains("[Reply 3]"));
            }
            if pass == 0 {
                compacted.insert(
                    compacted.len() - 1,
                    assistant(&"other details ".repeat(300)),
                );
                compacted = compact(&compacted, "Revised overview");
            }
        }
    }

    fn model_summary(current_state: &str) -> String {
        format!(
            "### Primary Request\nPrior requests\n### Pending Tasks\nNone\n### Current Work\nOverall\n### Current State\n{current_state}"
        )
    }

    fn answered_pair(question: &str, answer: &str, run: &str) -> [Value; 2] {
        let mut opening = user(question);
        astra_turn_types::mark_run_user_input(&mut opening, run, true);
        let mut response = assistant(answer);
        astra_turn_core::cloud::answered_history::bind_final_answer(
            &mut response,
            run,
            &format!("{answer}\n"),
        );
        [opening, response]
    }

    #[tokio::test]
    async fn settled_opening_survives_grounding_install_and_restore() {
        use crate::turn::llm::model_origin::compaction_input;
        use crate::turn::wire_assembly::project_runtime_roles;
        use astra_turn_core::cloud::answered_history::ANSWERED;
        use astra_turn_core::cloud_summary::test_support::MockSummaryClient;
        use astra_turn_core::cloud_summary::{
            InlineSummaryHistoryProjection, SummaryOpeningStatus,
            generate_inline_summary_with_opening,
        };
        use astra_turn_core::prompt_facing::sanitize_canonical_continuation_messages_with_turn_semantics as restore;

        let [opening, response] = answered_pair(
            "Which workshops?",
            &"workshop details ".repeat(300),
            "answered-run",
        );
        let source = vec![opening, response, user("Help with an unrelated exam.")];
        let keep = summary_keep_mask(&source, 2, SummaryCoverage::Semantic).unwrap();
        let (public, opening) = compaction_input(&source[..2], &keep[..2]).unwrap();
        assert_eq!(opening, SummaryOpeningStatus::Paired);
        assert!(
            !serde_json::to_string(&public)
                .unwrap()
                .contains("answered-run")
        );
        let model = model_summary(
            "[Reply 1] Workshop details were provided.\n```text\n[Reply 1] Current State fenced wrong attribution.\n```\n> [Reply 1] Quoted wrong attribution.\n`[Reply 1] Inline-code wrong attribution.`\n- [Reply 1] List wrong attribution.",
        )
        .replacen(
            "### Primary Request\nPrior requests",
            "### Primary Request\nWorkshop inquiry completed.",
            1,
        )
        .replacen(
            "### Current Work\nOverall",
            "### Current Work\n```text\n[Reply 1] Fenced wrong attribution.\n```",
            1,
        );
        let client = MockSummaryClient::success(&format!(
            "~~~markdown\n{model}\n### All User Messages\nFabricated transcript\n~~~"
        ));
        let summary = generate_inline_summary_with_opening(
            &[],
            &public,
            InlineSummaryHistoryProjection::Semantic,
            opening,
            &client,
        )
        .await
        .unwrap();
        assert!(summary.contains("### Primary Request\nWorkshop inquiry completed."));
        assert!(summary.contains("Fenced wrong attribution."));
        assert!(!summary.contains("Fabricated transcript"));
        assert!(!summary.contains("~~~markdown"));

        let (candidate, _) = prepare_conversation_summary(
            &source,
            2,
            conversation_summary_message(2, &summary),
            0,
            32000,
            None,
            None,
        )
        .unwrap();
        assert_eq!(
            candidate.messages[0][ANSWERED],
            "[Assistant Summary] Workshop details were provided."
        );
        let projected = project_runtime_roles(&restore(candidate.messages).unwrap());
        let text = serde_json::to_string(&projected).unwrap();
        assert_eq!(text.matches("Which workshops?").count(), 1);
        assert!(text.contains("Workshop inquiry completed."));
        assert!(text.contains("Workshop details were provided."));
        assert!(text.contains("Help with an unrelated exam."));

        let mut ongoing = user("What is still ongoing?");
        astra_turn_types::mark_run_user_input(&mut ongoing, "ongoing-run", true);
        let ongoing_source = vec![ongoing, assistant("Still investigating.")];
        let ongoing_keep =
            summary_keep_mask(&ongoing_source, 2, SummaryCoverage::Semantic).unwrap();
        let (ongoing_public, ongoing_status) =
            compaction_input(&ongoing_source, &ongoing_keep).unwrap();
        assert_eq!(ongoing_status, SummaryOpeningStatus::Unpaired);
        let client = MockSummaryClient::success(&model_summary("Still working."));
        let summary = generate_inline_summary_with_opening(
            &[],
            &ongoing_public,
            InlineSummaryHistoryProjection::Semantic,
            ongoing_status,
            &client,
        )
        .await
        .unwrap();
        assert!(summary.contains("### Primary Request\n- \"What is still ongoing?\""));
        assert!(!summary.contains("### Primary Request\nPrior requests"));
    }

    #[test]
    fn literal_reply_labels_stay_unambiguous_in_previews_and_semantic_compaction() {
        use crate::turn::llm::model_origin::compaction_input;
        use crate::turn::wire_assembly::project_runtime_roles;
        use astra_turn_core::cloud::answered_history::ANSWERED;
        use astra_turn_core::prompt_facing::sanitize_canonical_continuation_messages_with_turn_semantics as restore;

        let long_a = format!("ALPHA_ANSWER_START {}", "details ".repeat(300));
        let long_c = format!("CHARLIE_ANSWER_START {}", "details ".repeat(300));
        let [a_opening, a_response] = answered_pair("Ticket A?", &long_a, "run-a");
        let [b_opening, b_response] =
            answered_pair("Ticket B?", "[Reply 1] Example for ticket B.", "run-b");
        let [c_opening, c_response] = answered_pair("Ticket C?", &long_c, "run-c");
        let call = json!({"role":"assistant","content":"Inspecting ticket C.","tool_calls":[{
            "id":"call-c","type":"function","function":{"name":"read_file","arguments":"{}"}
        }]});
        let progress = json!({"role":"assistant","content":[{
            "type":"text",
            "text":"Ticket C progress.\n[Reply 7] Still checking ticket C.\n[Reply 7] Still checking ticket C."
        }]});
        let source = vec![
            a_opening,
            a_response,
            b_opening,
            b_response,
            call,
            tool_with_id("call-c", "ticket C tool observation"),
            progress,
            c_opening,
            c_response,
            assistant("[Reply 8] Retained C context."),
            user("Current request"),
        ];
        let original = source.clone();
        let keep = summary_keep_mask(&source, 9, SummaryCoverage::Semantic).unwrap();
        let preview = build_spill_summary(&source[..9], &keep[..9]);
        assert!(!preview.contains("ALPHA_ANSWER_START"));
        assert!(!preview.contains("CHARLIE_ANSWER_START"));
        assert!(!preview.contains("Example for ticket B."));
        assert_eq!(preview.matches("Still checking ticket C.").count(), 2);
        assert!(preview.contains("read_file"));

        let public = compaction_input(&source[..9], &keep[..9]).unwrap().0;
        assert!(
            !public[1]["content"]
                .as_str()
                .unwrap()
                .starts_with("[Reply 1]")
        );
        assert!(
            public[8]["content"]
                .as_str()
                .unwrap()
                .starts_with("[Reply 8] ")
        );
        assert_eq!(public[3]["content"], source[3]["content"]);
        assert_eq!(public[6]["content"], source[6]["content"]);

        let (candidate, _) = prepare_mechanical_summary(
            &source,
            &keep,
            astra_turn_core::cloud::history_summary::history_summary_message(preview),
            0,
            32000,
            None,
            None,
        )
        .unwrap();
        assert_eq!(candidate.messages[0][ANSWERED], "[Answer omitted]");
        assert_eq!(
            candidate.messages[2][ANSWERED],
            "[Assistant] [Reply 1] Example for ticket B."
        );
        assert_eq!(candidate.messages[3][ANSWERED], "[Answer omitted]");
        let projected = project_runtime_roles(&restore(candidate.messages).unwrap());
        let text = serde_json::to_string(&projected).unwrap();
        assert!(!text.contains("ALPHA_ANSWER_START"));
        assert!(!text.contains("CHARLIE_ANSWER_START"));
        assert_eq!(text.matches("Example for ticket B.").count(), 1);
        assert_eq!(text.matches("Still checking ticket C.").count(), 2);
        assert!(text.contains("read_file"));

        let (candidate, _) = prepare_conversation_summary(
            &source,
            9,
            conversation_summary_message(
                9,
                &model_summary("[Reply 1] B: postponed.\n[Reply 8] C: completed."),
            ),
            0,
            32000,
            None,
            None,
        )
        .unwrap();
        assert_eq!(candidate.messages[0][ANSWERED], "[Answer omitted]");
        assert_eq!(
            candidate.messages[2][ANSWERED],
            "[Assistant] [Reply 1] Example for ticket B."
        );
        assert_eq!(
            candidate.messages[3][ANSWERED],
            "[Assistant Summary] C: completed."
        );
        let summary = candidate.messages[1]["content"].as_str().unwrap();
        assert!(summary.contains("B: postponed."));
        assert!(!summary.contains("[Reply 1] B: postponed."));
        assert!(!summary.contains("C: completed."));
        assert_eq!(source, original);
    }

    #[test]
    fn adjacent_short_answered_history_shares_wrappers_and_preserves_request_order() {
        use crate::turn::llm::model_origin::compaction_input;
        use crate::turn::wire_assembly::{
            project_runtime_roles, take_runtime_system_context_messages,
        };

        let batch_tokens = crate::prompts::estimate_message_batch_tokens;
        let mut source = (0..30)
            .flat_map(|pair| answered_pair("Status?", "OK", &format!("run-{pair}")))
            .collect::<Vec<_>>();
        source.push(user("What changed?"));
        let original = source.clone();
        let (candidate, _) = prepare_conversation_summary(
            &source,
            60,
            conversation_summary_message(60, "Status checks completed."),
            0,
            32000,
            None,
            None,
        )
        .expect("shared wrappers make the short-answer batch profitable");
        assert_eq!(source, original);

        let projected = project_runtime_roles(&candidate.messages);
        let before = batch_tokens(&source);
        let after = batch_tokens(&candidate.messages);
        assert_eq!(after, batch_tokens(&projected));
        assert!(after < before);
        assert_eq!(
            candidate.tokens_before - candidate.tokens_after,
            (before - after) as u64
        );
        let groups = projected
            .iter()
            .filter(|message| {
                message["content"]
                    .as_str()
                    .is_some_and(|text| text.contains("<conversation-history>"))
            })
            .collect::<Vec<_>>();
        // The installed global summary is a hard boundary between the first
        // answered opening and the remaining adjacent run.
        assert_eq!(groups.len(), 2);
        assert!(groups.iter().all(|message| message["role"] == "assistant"));
        let text = groups
            .iter()
            .map(|message| message["content"].as_str().unwrap())
            .collect::<Vec<_>>()
            .join("\n");
        assert_eq!(text.matches("<conversation-history>").count(), 2);
        assert_eq!(text.matches("[User]").count(), 30);
        assert_eq!(text.matches("[Assistant] \"OK\"").count(), 30);
        assert!(!text.contains("run-"));
        assert!(
            !projected
                .iter()
                .any(|message| message["role"] == "user" && message["content"] == "Status?")
        );
        assert_eq!(projected.last(), source.last());
        let mut drained = candidate.messages.clone();
        assert!(take_runtime_system_context_messages(&mut drained).is_empty());
        assert_eq!(drained, projected);

        let body = crate::turn::llm::client::build_provider_request_body(
            &candidate.messages,
            &[],
            "test",
            "openai",
            None,
            None,
            false,
            &astra_turn_core::thinking_config::ThinkingConfig::Off,
        );
        assert_eq!(body["messages"], json!(projected));
        let keep = vec![true; candidate.messages.len()];
        let replay = compaction_input(&candidate.messages, &keep).unwrap().0;
        let replay_groups = replay
            .iter()
            .filter(|message| {
                message["content"]
                    .as_str()
                    .is_some_and(|text| text.contains("<conversation-history>"))
            })
            .collect::<Vec<_>>();
        assert_eq!(replay_groups, groups);
    }

    #[test]
    fn first_summary_rejects_a_candidate_that_grows_after_projection() {
        use astra_turn_core::cloud::answered_history::ANSWERED;

        let batch_tokens = crate::prompts::estimate_message_batch_tokens;
        let [opening, response] = answered_pair("Status?", &"a".repeat(400), "run");
        let mut omitted = opening.clone();
        omitted[ANSWERED] = json!("[Answer omitted]");
        let source = vec![opening, response, user("Current question")];
        let summary = astra_turn_core::cloud::history_summary::history_summary_message(
            "### Primary Request\nCheck status\n### Pending Tasks\nNone\n### Current Work\nDone\n### Current State\nAll checks passed.".into(),
        );
        let candidate = vec![omitted, summary.clone(), source[2].clone()];
        let projected = crate::turn::wire_assembly::project_runtime_roles(&candidate);
        assert_eq!(batch_tokens(&candidate), batch_tokens(&projected));
        assert!(batch_tokens(&projected) > batch_tokens(&source));
        assert!(prepare_conversation_summary(&source, 2, summary, 0, 32000, None, None).is_none());
    }

    #[test]
    fn unpairable_reply_notes_stay_in_the_global_summary_without_reply_ids() {
        use crate::turn::llm::model_origin::compaction_input;
        use astra_turn_core::cloud::answered_history::{ANSWERED, long_replies};

        let long = "a".repeat(700);
        let [opening, response] = answered_pair("opening", &long, "run");
        let mut source = vec![opening, user("same-run supplement"), response, user("next")];
        astra_turn_types::mark_run_user_input(&mut source[1], "run", false);
        let keep = summary_keep_mask(&source, 3, SummaryCoverage::Semantic).unwrap();
        assert!(long_replies(&source[..3], &keep[..3]).is_empty());
        let public = compaction_input(&source[..3], &keep[..3]).unwrap().0;
        assert!(
            !public[2]["content"]
                .as_str()
                .unwrap()
                .starts_with("[Reply ")
        );

        let (candidate, _) = prepare_conversation_summary(
            &source,
            3,
            conversation_summary_message(3, &model_summary("[Reply 2] Keep this conclusion.")),
            0,
            32000,
            None,
            None,
        )
        .unwrap();
        let summary = candidate
            .messages
            .iter()
            .find(|message| {
                astra_turn_core::cloud::history_summary::history_summary_text(message).is_some()
            })
            .unwrap();
        let text = summary["content"].as_str().unwrap();
        assert!(text.contains("Overall") && text.contains("Keep this conclusion."));
        assert!(!text.contains("[Reply 2]"));
        assert!(candidate.messages[0].get(ANSWERED).is_none());
        assert!(
            !serde_json::to_string(&candidate.messages)
                .unwrap()
                .contains(&long)
        );
    }

    #[test]
    fn reply_notes_and_attachment_use_the_same_spill_candidates() {
        use crate::turn::llm::model_origin::compaction_input;
        use astra_turn_core::cloud::answered_history::{ANSWERED, long_replies};

        let long = "a".repeat(700);
        let source = (0..10)
            .flat_map(|pair| {
                answered_pair(&format!("question {pair}"), &long, &format!("run-{pair}"))
            })
            .collect::<Vec<_>>();
        let keep = summary_keep_mask(&source, 18, SummaryCoverage::Semantic).unwrap();
        let expected = (1..9).rev().map(|pair| pair * 2 + 1).collect::<Vec<_>>();
        assert_eq!(long_replies(&source[..18], &keep[..18]), expected);
        let public = compaction_input(&source[..18], &keep[..18]).unwrap().0;
        assert!(
            !public[1]["content"]
                .as_str()
                .unwrap()
                .starts_with("[Reply ")
        );
        assert!(
            public[3]["content"]
                .as_str()
                .unwrap()
                .starts_with("[Reply 3] ")
        );
        let notes = model_summary(
            &expected
                .iter()
                .map(|index| format!("[Reply {index}] summary **{index}**\n"))
                .collect::<String>(),
        );
        let (candidate, _) = prepare_conversation_summary(
            &source,
            18,
            conversation_summary_message(18, &notes),
            0,
            32000,
            None,
            None,
        )
        .unwrap();
        let receipt = |pair| {
            let question = format!("question {pair}");
            candidate
                .messages
                .iter()
                .find(|message| message["content"].as_str() == Some(question.as_str()))
                .and_then(|message| message.get(ANSWERED))
                .and_then(Value::as_str)
                .unwrap()
                .to_owned()
        };
        assert_eq!(receipt(0), "[Answer omitted]");
        assert_eq!(receipt(1), "[Assistant Summary] summary **3**");
        assert!(
            !serde_json::to_string(&candidate.messages)
                .unwrap()
                .contains("[Reply ")
        );
    }

    #[test]
    fn plain_text_answered_pairs_still_save_tokens() {
        use astra_turn_core::cloud::answered_history::ANSWERED;

        let answer = "a".repeat(600);
        let mut source = (0..3)
            .flat_map(|pair| {
                answered_pair(&format!("question {pair}"), &answer, &format!("run-{pair}"))
            })
            .collect::<Vec<_>>();
        source.push(user("current request"));
        let (candidate, _) = prepare_conversation_summary(
            &source,
            6,
            conversation_summary_message(6, "Global conclusions only."),
            0,
            32000,
            None,
            None,
        )
        .expect("omitting uneconomical copies preserves the generated summary");
        assert!(candidate.tokens_after < candidate.tokens_before);
        let latest = candidate
            .messages
            .iter()
            .find(|message| message["content"] == "question 2")
            .and_then(|message| message.get(ANSWERED))
            .and_then(Value::as_str)
            .unwrap();
        assert!(latest.starts_with("[Assistant] "));
        assert!(candidate.messages.iter().any(|message| {
            message.get(ANSWERED).and_then(Value::as_str) == Some("[Answer omitted]")
        }));
    }

    #[test]
    fn answered_history_requires_a_matching_settled_response() {
        use astra_turn_core::cloud::answered_history::{ANSWERED, COMPLETED_FOR};
        let mut source = vec![
            user("A"),
            assistant(&"long partial answer ".repeat(300)),
            user("B"),
        ];
        astra_turn_types::mark_run_user_input(&mut source[0], "a", true);
        for (owner, opening) in [
            (None, true),
            (Some("different"), true),
            (Some("a"), false),
            (Some("a"), true),
        ] {
            astra_turn_types::mark_run_user_input(&mut source[0], "a", opening);
            source[1][COMPLETED_FOR] = json!(owner);
            let (candidate, _) = prepare_conversation_summary(
                &source,
                2,
                conversation_summary_message(2, "Some history"),
                0,
                32000,
                None,
                None,
            )
            .unwrap();
            let receipt = candidate.messages[0].get(ANSWERED);
            if opening && owner == Some("a") {
                assert_eq!(receipt.and_then(Value::as_str), Some("[Answer omitted]"));
                assert!(
                    !candidate.messages[1]["content"]
                        .as_str()
                        .unwrap()
                        .contains("long partial answer")
                );
            } else {
                assert!(receipt.is_none());
            }
        }
    }

    #[test]
    fn multiline_inline_examples_stay_global_while_direct_note_attaches() {
        use astra_turn_core::cloud::answered_history::ANSWERED;

        let answer = "original ".repeat(300);
        let [opening, response] = answered_pair("question", &answer, "run");
        let source = vec![opening, response, user("next")];
        let image = "![diagram\n[Reply 1] alt text\n](example.png)";
        let link = "[guide\n[Reply 1] link text\n](https://example.com)";
        let note = "[Reply 1] Keep **this** [summary](local:note).";
        let (candidate, _) = prepare_conversation_summary(
            &source,
            2,
            conversation_summary_message(
                2,
                &model_summary(&format!("{image}\n\n{link}\n\n{note}")),
            ),
            0,
            32000,
            None,
            None,
        )
        .unwrap();

        assert_eq!(
            candidate.messages[0][ANSWERED],
            "[Assistant Summary] Keep **this** [summary](local:note)."
        );
        let summary = candidate.messages[1]["content"].as_str().unwrap();
        assert!(summary.contains(image));
        assert!(summary.contains(link));
        assert!(!summary.contains(note));
    }

    #[test]
    fn ambiguous_or_oversized_reply_notes_never_restore_answer_text() {
        use astra_turn_core::cloud::answered_history::ANSWERED;

        let answer = "original ".repeat(300);
        let [opening, response] = answered_pair("question", &answer, "run");
        let source = vec![opening, response, user("next")];
        for notes in [
            "Overall\n[Reply 1] first\n[Reply 1] second".to_owned(),
            format!("Overall\n[Reply 1] {}", "n".repeat(700)),
            "Overall\n[Reply 1]".to_owned(),
            "Overall\n[Reply 1]missing-space".to_owned(),
        ] {
            let (candidate, _) = prepare_conversation_summary(
                &source,
                2,
                conversation_summary_message(2, &model_summary(&notes)),
                0,
                32000,
                None,
                None,
            )
            .unwrap();
            assert_eq!(
                candidate.messages[0].get(ANSWERED).and_then(Value::as_str),
                Some("[Answer omitted]")
            );
            assert!(
                candidate.messages[1]["content"]
                    .as_str()
                    .unwrap()
                    .contains("Overall")
            );
            assert!(
                !serde_json::to_string(&candidate.messages)
                    .unwrap()
                    .contains("original ")
            );
        }
    }

    #[test]
    fn multimodal_and_interrupted_turns_do_not_acquire_reply_labels() {
        use astra_turn_core::cloud::answered_history::long_replies;

        let answer = "a".repeat(700);
        let [opening, response] = answered_pair("question", &answer, "run");
        let mut source = vec![opening, response];
        assert_eq!(long_replies(&source, &[true, false]), vec![1]);
        source[0]["content"] = json!([{"type":"text","text":"question"}]);
        assert!(long_replies(&source, &[true, false]).is_empty());
        source[0]["content"] = json!("question");
        source[1][astra_turn_core::prompt_facing::INCOMPLETE_TOOL_GROUP_FIELD] = json!(true);
        assert!(long_replies(&source, &[true, false]).is_empty());
    }

    #[test]
    fn normal_tier_no_compaction() {
        let msgs = vec![user("hello"), assistant("hi"), tool(&"x".repeat(5000))];
        let result = compact_tiered_impl(&msgs, 25, CompactionTier::Normal, None).messages;
        assert_eq!(result.len(), 3);
        // Content unchanged
        assert_eq!(
            result[2].get("content").unwrap().as_str().unwrap().len(),
            5000
        );
    }

    #[test]
    fn under_budget_no_compaction() {
        let msgs = vec![user("small"), tool("tiny")];
        let result =
            compact_tiered_impl(&msgs, 25000, CompactionTier::AggressivePrune, None).messages;
        assert_eq!(result, msgs);
    }

    #[test]
    fn aggressive_prune_never_orphans_tool_results() {
        let mut messages = vec![user("complete a long tool-driven task")];
        for index in 0..8 {
            messages.push(json!({
                "role": "assistant",
                "content": null,
                "tool_calls": [{
                    "id": format!("call-{index}"),
                    "type": "function",
                    "function": {"name": "read_file", "arguments": "{}"}
                }]
            }));
            messages.push(tool_with_id(
                &format!("call-{index}"),
                &format!("result {index}: {}", "evidence ".repeat(200)),
            ));
        }

        let result = compact_tiered_impl(&messages, 1, CompactionTier::AggressivePrune, None);
        let retained_call_ids: HashSet<&str> = result
            .messages
            .iter()
            .filter_map(|message| message.get("tool_calls").and_then(Value::as_array))
            .flatten()
            .filter_map(|call| call.get("id").and_then(Value::as_str))
            .collect();

        for result_message in result
            .messages
            .iter()
            .filter(|message| message.get("role").and_then(Value::as_str) == Some("tool"))
        {
            let result_id = result_message["tool_call_id"]
                .as_str()
                .expect("tool result id");
            assert!(
                retained_call_ids.contains(result_id),
                "compaction retained orphan tool result {result_id}: {:#?}",
                result.messages
            );
        }
    }

    // --- CompactResult / CompactBoundary tests ---

    #[test]
    fn with_result_normal_tier_no_boundary() {
        let msgs = vec![user("hello"), tool("world")];
        let result = compact_tiered_impl(&msgs, 25, CompactionTier::Normal, None);
        assert_eq!(result.tier, CompactionTier::Normal);
        assert!(
            result.boundary.is_none(),
            "Normal tier should produce no boundary"
        );
        assert_eq!(result.messages.len(), 2);
    }

    #[test]
    fn with_result_under_budget_no_boundary() {
        let msgs = vec![user("hello"), tool("world")];
        let result = compact_tiered_impl(&msgs, 25000, CompactionTier::AggressivePrune, None);
        assert!(
            result.boundary.is_none(),
            "Under-budget should produce no boundary"
        );
    }

    #[test]
    fn over_budget_but_ineligible_history_does_not_emit_compaction_boundary() {
        let msgs = vec![
            user(&"current user input ".repeat(500)),
            assistant("short reply"),
        ];

        let result = compact_tiered_impl(&msgs, 1, CompactionTier::CompactHistory, None);

        assert_eq!(
            result.messages, msgs,
            "the compactor must not mutate the current user input just to satisfy a budget"
        );
        assert!(
            result.boundary.is_none(),
            "a boundary is evidence that the provider-visible history changed"
        );
    }

    #[test]
    fn budget_pressure_preserves_uncovered_user_turns() {
        let msgs = vec![
            user("session anchor"),
            user(&"obsolete request ".repeat(500)),
            assistant("answer that only belongs to the obsolete request"),
            user("latest request"),
            assistant("latest answer"),
        ];

        let result = compact_tiered_impl(&msgs, 100, CompactionTier::AggressivePrune, None);

        assert_eq!(
            result.messages, msgs,
            "pressure does not authorize deleting uncovered user turns"
        );
        assert!(result.messages.iter().any(|message| {
            message.get("content").and_then(Value::as_str) == Some("latest request")
        }));
        assert!(result.messages.iter().any(|message| {
            message.get("content").and_then(Value::as_str) == Some("latest answer")
        }));
    }

    #[test]
    fn budget_pressure_retains_uncovered_structured_tool_content() {
        let msgs = vec![
            user("inspect the document"),
            json!({
                "role": "assistant",
                "content": null,
                "tool_calls": [{
                    "id": "call-structured",
                    "type": "function",
                    "function": {"name": "read_file", "arguments": "{}"}
                }]
            }),
            json!({
                "role": "tool",
                "tool_call_id": "call-structured",
                "content": [
                    {"type": "document", "source": {"type": "base64", "data": "opaque"}},
                    {"type": "text", "text": "结构化工具证据".repeat(1_000)}
                ]
            }),
        ];

        let result = compact_tiered_impl(&msgs, 250, CompactionTier::AggressivePrune, None);

        assert_eq!(result.messages, msgs);

        let blocks = result.messages[2]["content"]
            .as_array()
            .expect("structured tool content");
        assert!(
            blocks
                .iter()
                .any(|block| block.get("type").and_then(Value::as_str) == Some("document")),
            "budget enforcement must preserve opaque provider content blocks"
        );
        assert!(result.boundary.is_none());
    }

    #[test]
    fn latest_parallel_tool_batch_retains_failure_and_uncovered_results() {
        let messages = vec![
            json!({"role":"user", "content":"inspect"}),
            json!({"role":"assistant", "content":"progress".repeat(100)}),
            json!({"role":"assistant", "content":"progress".repeat(100)}),
            json!({"role":"assistant", "tool_calls":[
                {"id":"failed", "type":"function", "function":{"name":"read_file", "arguments":"{}"}},
                {"id":"large", "type":"function", "function":{"name":"read_file", "arguments":"{}"}}
            ]}),
            json!({"role":"tool", "tool_call_id":"failed", "content":"source unavailable",
                "_astra_tool_result_advisories":["Tool outcome: {\"execution\":\"failed\"}"]}),
            json!({"role":"tool", "tool_call_id":"large", "content":"x".repeat(20_000)}),
            astra_turn_types::runtime_owned_message(
                "assistant",
                "runtime frame".repeat(100),
                astra_turn_types::RuntimeMessageDelivery::EphemeralControl,
            ),
        ];
        let compacted = compact_tiered_impl(&messages, 375, CompactionTier::AggressivePrune, None);
        let failed = compacted
            .messages
            .iter()
            .find(|message| message["tool_call_id"] == "failed")
            .unwrap();
        assert_eq!(
            failed["_astra_tool_result_advisories"][0],
            "Tool outcome: {\"execution\":\"failed\"}"
        );
        let large = compacted
            .messages
            .iter()
            .find(|message| message["tool_call_id"] == "large")
            .unwrap();
        assert_eq!(large["content"].as_str().unwrap().len(), 20_000);
        assert!(astra_turn_types::validate_canonical_tool_pairing(&compacted.messages).is_ok());
    }

    #[test]
    fn tiered_compaction_preserves_recoverable_artifact_projection() {
        let dir = tempfile::tempdir().expect("artifact dir");
        let persisted = astra_turn_core::tool_result_storage::persist_tool_result_for_compaction(
            dir.path(),
            "run-tiered",
            "call-artifact",
            "read_file",
            &"evidence\n".repeat(400),
        )
        .expect("persisted result");
        let artifact = json!({
            "role": "tool",
            "tool_call_id": "call-artifact",
            "content": persisted.replacement,
            astra_turn_core::tool_result_storage::TOOL_RESULT_RUN_ID_FIELD: "run-tiered",
            astra_turn_core::tool_result_storage::TOOL_RESULT_ARTIFACT_DESCRIPTOR_FIELD:
                serde_json::to_value(&persisted.descriptor).expect("descriptor json"),
        });
        let plain = json!({
            "role": "tool",
            "tool_call_id": "call-latest",
            "content": "latest evidence ".repeat(500),
        });
        let original_projection = artifact["content"].clone();
        let messages = vec![
            user("inspect the artifact"),
            json!({
                "role": "assistant",
                "content": null,
                "tool_calls": [{
                    "id": "call-artifact",
                    "type": "function",
                    "function": {"name": "read_file", "arguments": "{}"}
                }]
            }),
            artifact,
            plain,
        ];

        let result = compact_tiered_impl(&messages, 1, CompactionTier::CompactHistory, None);
        let retained = result
            .messages
            .iter()
            .find(|message| message["tool_call_id"] == "call-artifact")
            .expect("artifact message remains in tiered history");
        assert_eq!(retained["content"], original_projection);
        let descriptor =
            astra_turn_core::tool_result_storage::tool_result_artifact_descriptor(retained)
                .expect("typed descriptor remains attached");
        assert_eq!(
            astra_turn_core::tool_result_storage::read_verified_persisted_result(
                dir.path(),
                &descriptor,
                64 * 1024,
            )
            .expect("artifact remains recoverable"),
            "evidence\n".repeat(400)
        );
    }

    #[test]
    fn boundary_serialization_round_trip() {
        let boundary = CompactBoundary::new(CompactTrigger::Auto, CompactionTier::TrimSchemas)
            .with_pre_metrics(5000, 8)
            .with_post_count(6)
            .with_last_uuid("abc-123")
            .with_discovered_tools(vec!["mcp__k8s_logs".into(), "mcp__special".into()]);
        let json = serde_json::to_string(&boundary).unwrap();
        let restored: CompactBoundary = serde_json::from_str(&json).unwrap();
        assert_eq!(restored.tier, CompactionTier::TrimSchemas);
        assert_eq!(restored.trigger, CompactTrigger::Auto);
        assert_eq!(restored.pre_tokens, 5000);
        assert_eq!(restored.messages_before, 8);
        assert_eq!(restored.messages_after, 6);
        assert_eq!(restored.last_pre_compact_uuid.as_deref(), Some("abc-123"));
        assert_eq!(
            restored.discovered_tools,
            vec!["mcp__k8s_logs".to_string(), "mcp__special".to_string()]
        );
    }

    #[test]
    fn compact_tier_serialization() {
        for (tier, expected) in [
            (CompactionTier::Normal, "\"normal\""),
            (CompactionTier::TrimSchemas, "\"trim_schemas\""),
            (CompactionTier::CompactHistory, "\"compact_history\""),
            (CompactionTier::AggressivePrune, "\"aggressive_prune\""),
        ] {
            let s = serde_json::to_string(&tier).unwrap();
            assert_eq!(s, expected);
            let restored: CompactionTier = serde_json::from_str(&s).unwrap();
            assert_eq!(restored, tier);
        }
    }

    // --- CompactConfig tests ---

    #[test]
    fn compact_config_default_enables_semantic_summary() {
        let cfg = CompactConfig::default();
        assert!(cfg.enable_summary, "summary enabled by default");
        assert!(cfg.should_summarize(CompactionTier::CompactHistory));
        assert!(cfg.should_summarize(CompactionTier::AggressivePrune));
        assert!(!cfg.should_summarize(CompactionTier::TrimSchemas));
    }

    #[test]
    fn compact_config_summary_enabled_respects_min_tier() {
        let cfg = CompactConfig {
            enable_summary: true,
            summary_min_tier: CompactionTier::AggressivePrune,
            ..Default::default()
        };
        assert!(!cfg.should_summarize(CompactionTier::Normal));
        assert!(!cfg.should_summarize(CompactionTier::TrimSchemas));
        assert!(!cfg.should_summarize(CompactionTier::CompactHistory));
        assert!(cfg.should_summarize(CompactionTier::AggressivePrune));
    }

    #[test]
    fn compact_config_lower_min_tier() {
        let cfg = CompactConfig {
            enable_summary: true,
            summary_min_tier: CompactionTier::CompactHistory,
            ..Default::default()
        };
        assert!(!cfg.should_summarize(CompactionTier::Normal));
        assert!(!cfg.should_summarize(CompactionTier::TrimSchemas));
        assert!(cfg.should_summarize(CompactionTier::CompactHistory));
        assert!(cfg.should_summarize(CompactionTier::AggressivePrune));
    }

    // ═══════════════════════════════════════════════════════════════════
    // Long-conversation scenario: proves the full compaction pipeline
    // constrains context growth across 25 tool-call turns.
    // ═══════════════════════════════════════════════════════════════════

    /// Build a realistic long conversation: 25 user→assistant→tool rounds,
    /// each tool result is ~2KB (simulating file reads / bash output).
    fn build_long_conversation(rounds: usize, tool_result_size: usize) -> Vec<Value> {
        let mut msgs = Vec::new();
        for i in 0..rounds {
            msgs.push(json!({"role": "user", "content": format!("Do step {i}")}));
            let call_id = format!("call_{i}");
            msgs.push(json!({
                "role": "assistant",
                "content": "",
                "tool_calls": [{"id": call_id, "type": "function",
                    "function": {"name": "read_file", "arguments": format!(r#"{{"path":"src/file_{i}.rs"}}"#)}}]
            }));
            msgs.push(json!({
                "role": "tool",
                "tool_call_id": call_id,
                "content": format!("// file_{i}.rs\n{}", "x".repeat(tool_result_size))
            }));
            msgs.push(json!({"role": "assistant", "content": format!("Done with step {i}. The file has {} lines.", i * 10 + 50)}));
        }
        msgs
    }

    fn owned_tool_history(messages: &[Value]) -> Vec<Value> {
        let mut history = messages.to_vec();
        for message in &mut history {
            if message.get("role").and_then(Value::as_str) == Some("tool") {
                astra_turn_core::tool_result_storage::mark_tool_result_run_id(
                    message,
                    Some("run-micro-scenario"),
                )
                .expect("scenario tool result must have an execution owner");
            }
        }
        history
    }

    /// Scenario 1: Micro-compact alone reduces token count significantly
    /// before the heavier tiered compaction even runs.
    #[test]
    fn scenario_micro_compact_reduces_long_conversation() {
        let msgs = build_long_conversation(25, 2000);
        let original_tokens: usize = msgs
            .iter()
            .map(|m| {
                crate::prompts::estimate_str_tokens(
                    m.get("content").and_then(Value::as_str).unwrap_or(""),
                )
            })
            .sum();

        for protected_prefix_len in [None, Some(4)] {
            let dir = tempfile::tempdir().expect("session artifacts");
            let mut compacted = owned_tool_history(&msgs);
            let stats = compact_tool_results_adaptive_with_persistence_protected_prefix(
                &mut compacted,
                0.3,
                CompactStrategy::Normalized,
                Some(dir.path()),
                protected_prefix_len,
            );
            if let Some(len) = protected_prefix_len {
                assert_eq!(&compacted[..len], &owned_tool_history(&msgs)[..len]);
            }
            assert!(stats.results_compacted > 0);
            assert!(stats.tokens_saved > 0);
            let artifact_message = compacted
                .iter()
                .find(|message| {
                    astra_turn_core::tool_result_storage::tool_result_artifact_descriptor(message)
                        .is_some()
                })
                .expect("compaction must preserve a recoverable result");
            let descriptor = astra_turn_core::tool_result_storage::tool_result_artifact_descriptor(
                artifact_message,
            )
            .unwrap();
            assert_eq!(descriptor.run_id, "run-micro-scenario");
            assert_eq!(
                descriptor.call_id,
                artifact_message["tool_call_id"].as_str().unwrap()
            );
            let original = msgs
                .iter()
                .find(|message| {
                    message["role"] == "tool" && message["tool_call_id"] == descriptor.call_id
                })
                .unwrap();
            let recovered = astra_turn_core::tool_result_storage::read_verified_persisted_result(
                dir.path(),
                &descriptor,
                64 * 1024,
            )
            .expect("compacted evidence must be recoverable");
            assert_eq!(recovered, original["content"].as_str().unwrap());

            let post_tokens: usize = compacted
                .iter()
                .map(|m| {
                    crate::prompts::estimate_str_tokens(
                        m.get("content").and_then(Value::as_str).unwrap_or(""),
                    )
                })
                .sum();

            let savings_pct =
                ((original_tokens - post_tokens) as f64 / original_tokens as f64) * 100.0;
            assert!(
                savings_pct > 40.0,
                "micro-compact should save >40% tokens on tool-heavy conversation, got {savings_pct:.1}%"
            );
            // Message count unchanged — only content replaced
            assert_eq!(compacted.len(), msgs.len());
            // The most recent result remains inline under the canonical retention policy
            let last_tool = compacted
                .iter()
                .rev()
                .find(|m| m.get("role").and_then(Value::as_str) == Some("tool"))
                .unwrap();
            assert!(
                last_tool["content"].as_str().unwrap().contains("file_24"),
                "most recent tool result should be preserved"
            );
        }
    }

    /// Exercise microcompaction and the tiered pass against the same window.
    #[test]
    fn scenario_full_pipeline_bounds_context() {
        let msgs = build_long_conversation(30, 2500);
        let budget = crate::prompts::budget_for_model(Some("gpt-4o"));
        let budget_tokens = budget.effective_input_limit();

        // Step 1: micro-compact
        let dir = tempfile::tempdir().expect("session artifacts");
        let mut after_micro = owned_tool_history(&msgs);
        let stats = compact_tool_results_adaptive_with_persistence_protected_prefix(
            &mut after_micro,
            0.3,
            CompactStrategy::Normalized,
            Some(dir.path()),
            None,
        );
        assert!(stats.results_compacted > 0);

        // Step 2: estimate tokens and determine tier
        let est = crate::prompts::estimate_tokens(&after_micro, 0, 0);
        let tier = budget.compaction_tier(est);

        // Step 3: tiered compaction
        let result = compact_tiered_impl(&after_micro, budget_tokens, tier, None);

        // Verify: output is bounded
        let final_tokens = crate::prompts::estimate_tokens(&result.messages, 0, 0);
        let effective_limit = budget.effective_input_limit();
        assert!(
            final_tokens < effective_limit,
            "final tokens ({final_tokens}) should be under effective limit ({effective_limit})"
        );

        // Verify: boundary metadata is complete
        if let Some(ref b) = result.boundary {
            assert!(b.messages_before > 0);
            assert!(b.messages_after > 0);
            assert!(b.messages_after <= b.messages_before);
        }

        // Verify: recent context preserved
        let last_user = result
            .messages
            .iter()
            .rev()
            .find(|m| m.get("role").and_then(Value::as_str) == Some("user"));
        assert!(
            last_user.is_some(),
            "should preserve at least one user message"
        );
    }

    // ═══════════════════════════════════════════════════════════════════
    // Attention-critical scenarios: edge cases that stress context
    // quality after compaction, not just size reduction.
    // ═══════════════════════════════════════════════════════════════════

    /// Helper: count how many messages contain a substring.
    fn count_containing(msgs: &[Value], needle: &str) -> usize {
        msgs.iter()
            .filter(|m| {
                m.get("content")
                    .and_then(Value::as_str)
                    .map(|s| s.contains(needle))
                    .unwrap_or(false)
            })
            .count()
    }

    /// Helper: build an assistant message with a tool call.
    fn asst_call(call_id: &str, tool: &str, args: &str) -> Value {
        json!({
            "role": "assistant", "content": "",
            "tool_calls": [{"id": call_id, "type": "function",
                "function": {"name": tool, "arguments": args}}]
        })
    }

    /// Helper: build a tool result message.
    fn tool_result(call_id: &str, content: &str) -> Value {
        json!({"role": "tool", "tool_call_id": call_id, "content": content})
    }

    #[test]
    fn compaction_does_not_infer_duplicate_observations_from_a_path() {
        for second_args in [
            r#"{"path":"src/lib.rs"}"#,
            r#"{"path":"src/lib.rs","offset":20,"limit":10}"#,
        ] {
            let msgs = vec![
                user("inspect"),
                asst_call("c1", "read_file", r#"{"path":"src/lib.rs"}"#),
                tool_result("c1", "old contents"),
                asst_call("c2", "read_file", second_args),
                tool_result("c2", "new contents or a different range"),
                asst_call("c3", "read_file", r#"{"path":"other.rs"}"#),
                tool_result("c3", "latest observation"),
            ];
            let result = compact_tiered_impl(&msgs, 2, CompactionTier::CompactHistory, None);
            assert_eq!(result.messages[2], msgs[2]);
            assert_eq!(result.messages[4], msgs[4]);
            assert_eq!(result.messages[6], msgs[6]);
        }
    }

    #[test]
    fn aggressive_prune_preserves_latest_human_request_after_many_tool_rounds() {
        for latest in [
            user("CURRENT-CONSTRAINT: inspect only; do not modify files"),
            json!({"role":"user", "content":[{"type":"text", "text":"retain this exact constraint"}]}),
        ] {
            let mut messages = vec![user("old task"), assistant("old answer"), latest.clone()];
            for index in 0..12 {
                messages.push(asst_call(&format!("c{index}"), "custom", "{}"));
                messages.push(tool_result(&format!("c{index}"), &"evidence\n".repeat(100)));
            }
            let result = compact_tiered_impl(&messages, 500, CompactionTier::AggressivePrune, None);
            assert!(result.boundary.is_some());
            assert_eq!(
                result
                    .messages
                    .iter()
                    .filter(|message| *message == &latest)
                    .count(),
                1,
                "current user constraints must not depend on a synthetic copy"
            );
        }
    }

    /// Pruning an old user instruction must report a compaction boundary
    /// where the summary stage can capture omitted constraints.
    #[test]
    fn scenario_reports_boundary_when_old_instruction_is_pruned() {
        let mut msgs = Vec::new();
        // Turns 0-2: setup noise
        for i in 0..3 {
            msgs.push(user(&format!("Read config file {i}")));
            msgs.push(asst_call(
                &format!("c{i}"),
                "read_file",
                &format!(r#"{{"path":"config_{i}.yaml"}}"#),
            ));
            msgs.push(tool_result(
                &format!("c{i}"),
                &"setting: value\n".repeat(200),
            ));
            msgs.push(assistant(&format!("Config {i} loaded.")));
        }
        // Turn 3: THE CRITICAL INSTRUCTION (the needle)
        msgs.push(user(
            "CRITICAL: The database password changed to 'new_secret_42'. \
            Update all connection strings. Do NOT use the old password 'old_pass_7'.",
        ));
        msgs.push(assistant("Understood, I'll update all connection strings."));
        // Turns 4-19: more noise (file reads, edits)
        for i in 4..20 {
            msgs.push(user(&format!("Now edit file {i}")));
            msgs.push(asst_call(
                &format!("c{i}"),
                "read_file",
                &format!(r#"{{"path":"src/mod_{i}.rs"}}"#),
            ));
            msgs.push(tool_result(
                &format!("c{i}"),
                &format!(
                    "// mod_{i}.rs\n{}",
                    "fn handler() {{ todo!() }}\n".repeat(80)
                ),
            ));
            msgs.push(assistant(&format!("Updated module {i}.")));
        }

        // Micro-compact first
        let dir = tempfile::tempdir().expect("session artifacts");
        let mut after_micro = owned_tool_history(&msgs);
        let stats = compact_tool_results_adaptive_with_persistence_protected_prefix(
            &mut after_micro,
            0.3,
            CompactStrategy::Normalized,
            Some(dir.path()),
            None,
        );
        assert!(stats.results_compacted > 0);

        // Then aggressive prune (keep 4 recent turns)
        let result = compact_tiered_impl(&after_micro, 1250, CompactionTier::AggressivePrune, None);

        // An old instruction may be removed by tiered pruning, unlike tool compaction.
        let has_critical = result.messages.iter().any(|m| {
            m.get("content")
                .and_then(Value::as_str)
                .map(|s| s.contains("new_secret_42"))
                .unwrap_or(false)
        });

        // AggressivePrune drops old user/assistant pairs, so the needle may be gone.
        // But this proves the design constraint: if keep_recent_turns is too small,
        // critical instructions are lost. The test documents this boundary.
        if !has_critical {
            // Verify it was in a dropped turn (turn 3, which is old)
            let total_user_msgs = result
                .messages
                .iter()
                .filter(|m| m.get("role").and_then(Value::as_str) == Some("user"))
                .count();
            // With keep_recent=4, we keep turns 16-19 (8 user+assistant msgs)
            assert!(
                total_user_msgs <= 8,
                "if needle is lost, it's because aggressive prune dropped old turns"
            );
            // This is the motivation for LLM summary: it should capture the needle.
            // Verify the boundary exists so summary can be attached.
            assert!(
                result.boundary.is_some(),
                "boundary must exist so LLM summary can capture critical instructions"
            );
        }
    }

    /// Scenario 9: Context flip — user changes requirements mid-conversation.
    /// After compaction, the NEW requirement must be in recent turns,
    /// and the OLD requirement must not dominate.
    #[test]
    fn scenario_context_flip_new_requirement_dominates() {
        let mut msgs = Vec::new();
        // Phase 1 (turns 0-7): "Build a REST API in Python"
        msgs.push(user("Build a REST API in Python using Flask"));
        for i in 0..7 {
            msgs.push(asst_call(
                &format!("c{i}"),
                "bash",
                &format!(r#"{{"command":"echo 'python step {i}'"}}"#),
            ));
            msgs.push(tool_result(
                &format!("c{i}"),
                &format!("from flask import Flask\n{}", "# python code\n".repeat(200)),
            ));
            msgs.push(assistant(&format!("Python Flask step {i} done.")));
        }
        // THE FLIP: user changes to Rust
        msgs.push(user(
            "Actually, scratch all that. Rewrite everything in Rust using Axum. \
            Python is too slow for our use case.",
        ));
        // Phase 2 (turns 8-15): "Build in Rust with Axum"
        for i in 8..16 {
            msgs.push(asst_call(
                &format!("c{i}"),
                "bash",
                &format!(r#"{{"command":"cargo build step {i}"}}"#),
            ));
            msgs.push(tool_result(
                &format!("c{i}"),
                &format!("use axum::Router;\n{}", "// rust code\n".repeat(200)),
            ));
            msgs.push(assistant(&format!("Rust Axum step {i} done.")));
        }

        // Micro-compact + aggressive prune (keep 6 recent turns)
        let dir = tempfile::tempdir().expect("session artifacts");
        let mut after_micro = owned_tool_history(&msgs);
        let stats = compact_tool_results_adaptive_with_persistence_protected_prefix(
            &mut after_micro,
            0.3,
            CompactStrategy::Normalized,
            Some(dir.path()),
            None,
        );
        assert_eq!(
            stats.results_compacted, 0,
            "bash evidence must remain inline"
        );
        assert_eq!(after_micro, owned_tool_history(&msgs));
        let result = compact_tiered_impl(&after_micro, 1250, CompactionTier::AggressivePrune, None);

        // Count references to old vs new tech
        let python_refs = count_containing(&result.messages, "Python");
        let rust_refs = count_containing(&result.messages, "Rust");
        let axum_refs =
            count_containing(&result.messages, "Axum") + count_containing(&result.messages, "axum");

        // New requirement (Rust/Axum) should dominate over old (Python)
        assert!(
            rust_refs + axum_refs >= python_refs,
            "Rust/Axum refs ({}) should >= Python refs ({}) after compaction",
            rust_refs + axum_refs,
            python_refs
        );

        // The flip message should survive (it's the most recent user instruction
        // before phase 2, and keep_recent=6 covers turns 10-15)
        // But the flip is at turn 7.5 — it may be dropped by aggressive prune.
        // This documents the design boundary: LLM summary must capture the flip.
        let has_flip = result.messages.iter().any(|m| {
            m.get("content")
                .and_then(Value::as_str)
                .map(|s| s.contains("scratch all that"))
                .unwrap_or(false)
        });
        if !has_flip {
            assert!(
                result.boundary.is_some(),
                "if flip instruction is lost, boundary must exist for LLM summary to capture it"
            );
        }
    }

    // -----------------------------------------------------------------------
    // Unhappy-path / edge-case tests
    // -----------------------------------------------------------------------

    #[test]
    fn compact_tiered_empty_messages() {
        let result = compact_tiered_impl(&[], 25, CompactionTier::CompactHistory, None).messages;
        assert!(result.is_empty());
    }

    #[test]
    fn compact_tiered_single_system_message() {
        let msgs = vec![json!({"role": "system", "content": "You are helpful"})];
        let result = compact_tiered_impl(&msgs, 0, CompactionTier::AggressivePrune, None).messages;
        // System message should always survive
        assert_eq!(result.len(), 1);
        assert_eq!(result[0]["role"], "system");
    }

    #[test]
    fn compact_tiered_under_budget_no_change() {
        let msgs = vec![user("hello"), assistant("hi")];
        let result = compact_tiered_impl(&msgs, 250, CompactionTier::TrimSchemas, None);
        assert_eq!(result.messages.len(), 2);
        // Under budget → no boundary emitted
        assert!(result.boundary.is_none());
    }

    #[test]
    fn compact_boundary_invalid_json_deserialization() {
        let bad_json = r#"{"not_a_boundary": true}"#;
        let result: Result<CompactBoundary, _> = serde_json::from_str(bad_json);
        // Should either fail or produce default fields — not panic
        // CompactBoundary has defaults so it may deserialize with defaults
        if let Ok(b) = result {
            // Verify it has sensible defaults
            assert_eq!(b.pre_tokens, 0);
            assert_eq!(b.messages_before, 0);
        }
        // Either way: no panic
    }

    #[test]
    fn compact_tier_invalid_string_deserialization() {
        let result: Result<CompactionTier, _> = serde_json::from_str(r#""invalid_tier""#);
        assert!(
            result.is_err(),
            "Invalid tier string should fail deserialization"
        );
    }

    #[test]
    fn compact_tier_empty_string_deserialization() {
        let result: Result<CompactionTier, _> = serde_json::from_str(r#""""#);
        assert!(result.is_err());
    }

    // --- CompactBoundary builder & serde edge cases ---

    #[test]
    fn compact_boundary_new_defaults() {
        let b = CompactBoundary::new(CompactTrigger::Manual, CompactionTier::Normal);
        assert_eq!(b.pre_tokens, 0);
        assert_eq!(b.messages_before, 0);
        assert_eq!(b.messages_after, 0);
        assert!(b.last_pre_compact_uuid.is_none());
        assert!(b.summary.is_none());
        assert!(b.discovered_tools.is_empty());
    }

    #[test]
    fn compact_boundary_builder_chain() {
        let b = CompactBoundary::new(CompactTrigger::Auto, CompactionTier::AggressivePrune)
            .with_pre_metrics(10000, 50)
            .with_post_count(10)
            .with_last_uuid("uuid-123")
            .with_discovered_tools(vec!["bash".into()]);
        assert_eq!(b.pre_tokens, 10000);
        assert_eq!(b.messages_before, 50);
        assert_eq!(b.messages_after, 10);
        assert_eq!(b.last_pre_compact_uuid.as_deref(), Some("uuid-123"));
        assert_eq!(b.discovered_tools, vec!["bash"]);
    }

    #[test]
    fn compact_boundary_serde_round_trip() {
        let b = CompactBoundary::new(CompactTrigger::Auto, CompactionTier::TrimSchemas)
            .with_pre_metrics(5000, 20)
            .with_post_count(8);
        let json = serde_json::to_string(&b).unwrap();
        let back: CompactBoundary = serde_json::from_str(&json).unwrap();
        assert_eq!(back.trigger, CompactTrigger::Auto);
        assert_eq!(back.pre_tokens, 5000);
        assert_eq!(back.messages_before, 20);
        assert_eq!(back.messages_after, 8);
    }

    #[test]
    fn compact_boundary_serde_skips_empty_vecs() {
        let b = CompactBoundary::new(CompactTrigger::Manual, CompactionTier::Normal);
        let json = serde_json::to_string(&b).unwrap();
        assert!(
            !json.contains("discovered_tools"),
            "empty discovered_tools should be skipped"
        );
        assert!(!json.contains("summary"), "None summary should be skipped");
    }

    #[test]
    fn compact_trigger_serde_snake_case() {
        let json = serde_json::to_string(&CompactTrigger::Manual).unwrap();
        assert_eq!(json, r#""manual""#);
        let json = serde_json::to_string(&CompactTrigger::Auto).unwrap();
        assert_eq!(json, r#""auto""#);
    }

    #[test]
    fn compact_trigger_deserialize_rejects_camel_case() {
        let result = serde_json::from_str::<CompactTrigger>(r#""Manual""#);
        assert!(result.is_err());
    }

    #[test]
    fn compact_boundary_with_zero_pre_metrics() {
        let b = CompactBoundary::new(CompactTrigger::Auto, CompactionTier::CompactHistory)
            .with_pre_metrics(0, 0)
            .with_post_count(0);
        let json = serde_json::to_string(&b).unwrap();
        let back: CompactBoundary = serde_json::from_str(&json).unwrap();
        assert_eq!(back.pre_tokens, 0);
        assert_eq!(back.messages_before, 0);
    }
}

#[cfg(test)]
mod mechanical_owner_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn superseded_controls_release_space_without_dropping_expired_semantic_inputs() {
        use crate::turn::wire_assembly::{
            RuntimeAuthorityKind, required_append_only_runtime_authority_message,
        };
        use astra_turn_types::RuntimeAuthorityLifetime::CurrentUserTurn;
        let snapshot = |text| {
            required_append_only_runtime_authority_message(
                text,
                RuntimeAuthorityKind::RuntimeContextSnapshot,
                CurrentUserTurn,
            )
            .unwrap()
            .unwrap()
        };
        let mut messages = vec![
            json!({"role":"user","content":"Original task"}),
            snapshot("old snapshot"),
        ];
        let obsolete = messages[1].clone();
        let mut semantic = Vec::new();
        for producer in ["background_task_notification", "mailbox"] {
            let kind = format!("{producer}:sha256:{}", "a".repeat(64));
            for text in ["unique earlier finding", "later outcome"] {
                let content = astra_turn_types::render_append_only_runtime_authority_frame(
                    &kind,
                    CurrentUserTurn,
                    text,
                )
                .unwrap();
                let mut frame = json!({"role":"user","content":content});
                astra_turn_types::mark_append_only_required_context(
                    &mut frame,
                    &kind,
                    CurrentUserTurn,
                );
                semantic.push(frame);
            }
        }
        messages.extend(semantic.clone());
        messages.extend([
            json!({"role":"user","content":"What did the child find?"}),
            snapshot("current snapshot"),
            json!({"role":"assistant","tool_calls":[{"id":"skill","type":"function","function":{"name":"skill","arguments":"{}"}}]}),
            json!({"role":"tool","tool_call_id":"skill","content":"complete skill instructions"}),
        ]);
        let protected = messages.last().unwrap().clone();
        let protect = |rows: &[Value]| rows.iter().map(|row| row == &protected).collect();
        let result =
            compact_tiered_impl(&messages, 1, CompactionTier::CompactHistory, Some(&protect));
        assert!(!result.messages.contains(&obsolete));
        assert!(result.messages.contains(&protected));
        for frame in semantic {
            assert!(result.messages.contains(&frame));
        }
        astra_turn_types::validate_canonical_tool_pairing(&result.messages).unwrap();
        let invalid = |_: &[Value]| Vec::new();
        assert_eq!(
            compact_tiered_impl(&messages, 1, CompactionTier::CompactHistory, Some(&invalid))
                .messages,
            messages
        );

        let crossing = vec![
            messages[0].clone(),
            messages[messages.len() - 2].clone(),
            obsolete,
            protected,
            snapshot("replacement"),
        ];
        let result = compact_tiered_impl(&crossing, 1, CompactionTier::CompactHistory, None);
        assert_eq!(
            result.messages, crossing,
            "an interleaved tool-pair dependency retains its control witness"
        );
    }

    #[test]
    fn duplicate_compaction_preserves_current_turn_authority() {
        use crate::turn::wire_assembly::{
            RuntimeAuthorityKind, required_append_only_runtime_authority_message,
        };
        use astra_turn_types::RuntimeAuthorityLifetime::CurrentUserTurn;

        let work = required_append_only_runtime_authority_message(
            "Keep the current Work contract",
            RuntimeAuthorityKind::ActiveWorkAttemptStart,
            CurrentUserTurn,
        )
        .unwrap()
        .unwrap();
        let snapshot = required_append_only_runtime_authority_message(
            "{\"contexts\":[]}",
            RuntimeAuthorityKind::RuntimeContextSnapshot,
            CurrentUserTurn,
        )
        .unwrap()
        .unwrap();
        let mut messages = vec![
            json!({"role":"user", "content":"Complete the task"}),
            work.clone(),
            snapshot.clone(),
        ];
        for index in 0..12 {
            let id = format!("call-{index}");
            messages.push(json!({"role":"assistant", "content":null, "tool_calls":[{
                "id":id, "type":"function", "function":{"name":"read_file", "arguments":"{}"}
            }]}));
            messages.push(
                json!({"role":"tool", "tool_call_id":id, "content":"evidence ".repeat(1200)}),
            );
        }
        astra_turn_types::validate_canonical_tool_pairing(&messages).unwrap();

        let result = compact_tiered_impl(&messages, 3000, CompactionTier::AggressivePrune, None);

        assert!(result.messages.contains(&work));
        assert!(result.messages.contains(&snapshot));
        assert!(
            result
                .messages
                .iter()
                .any(|message| message["content"] == "Complete the task")
        );
        astra_turn_types::validate_canonical_tool_pairing(&result.messages).unwrap();
    }

    #[test]
    fn pressure_keeps_retry_response_and_does_not_revive_expired_authority() {
        use crate::turn::wire_assembly::{
            RuntimeAuthorityKind, required_append_only_runtime_authority_message,
        };
        use astra_turn_types::RuntimeAuthorityLifetime::NextAssistantDecision;

        let frame = |kind, content| {
            required_append_only_runtime_authority_message(content, kind, NextAssistantDecision)
                .unwrap()
                .unwrap()
        };
        let expired = frame(RuntimeAuthorityKind::ExecutionTimeBudget, "old deadline");
        let retry = frame(
            RuntimeAuthorityKind::OutputCapContinuation,
            "continue the response",
        );
        let partial = json!({"role":"assistant", "content":"unfinished response"});
        let mut messages = vec![
            json!({"role":"user", "content":"Complete the task"}),
            expired,
        ];
        for index in 0..8 {
            let id = format!("call-{index}");
            messages.push(json!({"role":"assistant", "content":null, "tool_calls":[{
                "id":id, "type":"function", "function":{"name":"read_file", "arguments":"{}"}
            }]}));
            messages.push(
                json!({"role":"tool", "tool_call_id":id, "content":"evidence ".repeat(1200)}),
            );
        }
        messages.extend([partial.clone(), retry.clone()]);
        let result = compact_tiered_impl(&messages, 3000, CompactionTier::AggressivePrune, None);

        let retry_index = result
            .messages
            .iter()
            .position(|message| message == &retry)
            .unwrap();
        assert_eq!(result.messages[retry_index - 1], partial);
        assert!(astra_turn_types::append_only_runtime_authority_is_active(
            &result.messages,
            retry_index
        ));
        assert!(result.messages.iter().enumerate().all(|(index, message)| {
            astra_turn_types::runtime_authority_kind(message) != Some("execution_time_budget")
                || !astra_turn_types::append_only_runtime_authority_is_active(
                    &result.messages,
                    index,
                )
        }));
        astra_turn_types::validate_canonical_tool_pairing(&result.messages).unwrap();
    }

    #[test]
    fn active_advisory_snapshot_keeps_uncovered_tool_evidence() {
        use crate::turn::wire_assembly::{
            RuntimeAuthorityKind, required_append_only_runtime_authority_message,
        };
        let call = json!({"role":"assistant", "content":"preceding decision ".repeat(100), "tool_calls":[{
            "id":"protected", "type":"function", "function":{"name":"read_file", "arguments":"{}"}
        }]});
        let result = json!({"role":"tool", "tool_call_id":"protected", "content":"unrelated evidence ".repeat(1200)});
        let frame = required_append_only_runtime_authority_message(
            "selected advisory",
            RuntimeAuthorityKind::RuntimeContextSnapshot,
            astra_turn_types::RuntimeAuthorityLifetime::CurrentUserTurn,
        )
        .unwrap()
        .unwrap();
        let mut messages = vec![
            json!({"role":"user", "content":"goal"}),
            call.clone(),
            result.clone(),
            frame.clone(),
        ];
        for index in 0..8 {
            let id = format!("later-{index}");
            messages.push(json!({"role":"assistant", "content":null, "tool_calls":[{
                "id":id, "type":"function", "function":{"name":"read_file", "arguments":"{}"}
            }]}));
            messages.push(
                json!({"role":"tool", "tool_call_id":id, "content":"other evidence ".repeat(800)}),
            );
        }
        let compacted = compact_tiered_impl(&messages, 3000, CompactionTier::AggressivePrune, None);
        assert!(compacted.messages.contains(&result));
        assert!(compacted.messages.contains(&frame));
        astra_turn_types::validate_canonical_tool_pairing(&compacted.messages).unwrap();
    }

    #[test]
    fn textless_output_cap_preserves_the_human_anchor_without_inventing_an_assistant() {
        use crate::turn::wire_assembly::{
            RuntimeAuthorityKind, required_append_only_runtime_authority_message,
        };
        for (has_partial, accepted) in [(false, true), (true, false)] {
            let content = json!({
                "schema":"output_cap_continuation.v1", "has_partial_response":has_partial, "instruction":"continue"
            });
            let frame = required_append_only_runtime_authority_message(
                &content.to_string(),
                RuntimeAuthorityKind::OutputCapContinuation,
                astra_turn_types::RuntimeAuthorityLifetime::NextAssistantDecision,
            )
            .unwrap()
            .unwrap();
            let messages = [json!({"role":"user","content":"goal"}), frame];
            let plan = authority_retention(&messages, None, None, true);
            assert_eq!(plan.is_some(), accepted);
            if let Some(plan) = plan {
                assert_eq!(plan.protected, [true, true]);
            }
        }
    }

    #[test]
    fn retry_after_other_runtime_frames_keeps_its_assistant_under_pressure() {
        use crate::turn::wire_assembly::{
            RuntimeAuthorityKind, required_append_only_runtime_authority_message,
        };
        for kind in [
            RuntimeAuthorityKind::OutputCapContinuation,
            RuntimeAuthorityKind::CanonicalWorkEstablishmentRetry,
        ] {
            let work = required_append_only_runtime_authority_message(
                "active Work",
                RuntimeAuthorityKind::ActiveWorkAttemptStart,
                astra_turn_types::RuntimeAuthorityLifetime::CurrentUserTurn,
            )
            .unwrap()
            .unwrap();
            let retry = required_append_only_runtime_authority_message(
                "retry the preceding response",
                kind,
                astra_turn_types::RuntimeAuthorityLifetime::NextAssistantDecision,
            )
            .unwrap()
            .unwrap();
            let assistant = json!({"role":"assistant", "content":"partial result"});
            let mut messages = vec![json!({"role":"user", "content":"goal"})];
            for index in 0..10 {
                let id = format!("call-{index}");
                messages.push(json!({"role":"assistant", "tool_calls":[{
                    "id":id, "type":"function", "function":{"name":"read_file", "arguments":"{}"}
                }]}));
                messages.push(
                    json!({"role":"tool", "tool_call_id":id, "content":"evidence ".repeat(800)}),
                );
            }
            messages.extend([assistant.clone(), work.clone(), retry.clone()]);
            astra_turn_types::validate_canonical_tool_pairing(&messages).unwrap();
            let result =
                compact_tiered_impl(&messages, 3000, CompactionTier::AggressivePrune, None);
            assert!(result.messages.ends_with(&[assistant, work, retry]));
            astra_turn_types::validate_canonical_tool_pairing(&result.messages).unwrap();
        }
    }

    #[test]
    fn responses_replay_content_is_not_shortened_only_in_canonical_history() {
        let text = "earlier answer ".repeat(1_000);
        let mut old = json!({"role":"assistant", "content":text});
        old[astra_core::model_wire::responses::CONTINUATION_KEY] = json!({
            "connection_id":"connection", "model":"model", "items":[{
                "type":"message", "role":"assistant", "content":[{"type":"output_text", "text":text}]
            }]
        });
        let mut messages = vec![json!({"role":"user", "content":"goal"}), old.clone()];
        for index in 0..2 {
            let id = format!("call-{index}");
            messages.push(json!({"role":"assistant", "tool_calls":[{"id":id, "type":"function", "function":{"name":"read_file", "arguments":"{}"}}]}));
            messages.push(
                json!({"role":"tool", "tool_call_id":id, "content":"evidence ".repeat(1_000)}),
            );
        }
        messages.push(json!({"role":"assistant", "content":"latest response"}));
        let result = compact_tiered_impl(&messages, 1, CompactionTier::CompactHistory, None);
        assert!(result.boundary.is_some());
        assert!(result.messages.contains(&old));
        let request = astra_core::model_wire::responses::request(
            "model",
            &result.messages,
            None,
            "connection",
            false,
            None,
        )
        .unwrap();
        assert!(serde_json::to_string(&request).unwrap().contains(&text));
    }

    #[test]
    fn malformed_or_anchorless_authority_fails_closed_during_compaction() {
        use crate::turn::wire_assembly::{
            RuntimeAuthorityKind, required_append_only_runtime_authority_message,
        };
        let frame = required_append_only_runtime_authority_message(
            "required control",
            RuntimeAuthorityKind::ActiveWorkAttemptStart,
            astra_turn_types::RuntimeAuthorityLifetime::CurrentUserTurn,
        )
        .unwrap()
        .unwrap();
        let mut malformed = frame.clone();
        malformed["content"] = json!("invalid frame");
        for messages in [
            vec![json!({"role":"user", "content":"goal"}), malformed],
            vec![frame],
        ] {
            let result = compact_tiered_impl(&messages, 1, CompactionTier::AggressivePrune, None);
            assert_eq!(result.messages, messages);
            assert!(result.boundary.is_none());
        }
    }

    #[test]
    fn every_raw_budget_tier_preserves_active_authority_and_compacts_old_results() {
        for tier in [
            CompactionTier::TrimSchemas,
            CompactionTier::CompactHistory,
            CompactionTier::AggressivePrune,
        ] {
            let content = astra_turn_types::render_append_only_runtime_authority_frame(
                "work",
                astra_turn_types::RuntimeAuthorityLifetime::CurrentUserTurn,
                "current Work contract",
            )
            .unwrap();
            let mut authority = json!({"role":"user", "content":content});
            astra_turn_types::mark_append_only_required_context(
                &mut authority,
                "work",
                astra_turn_types::RuntimeAuthorityLifetime::CurrentUserTurn,
            );
            let mut messages = vec![
                json!({"role":"system", "content":"stable contract"}),
                json!({"role":"user", "content":"initial goal"}),
                json!({"role":"assistant", "content":"old answer ".repeat(1000)}),
                json!({"role":"user", "content":"current goal"}),
                authority.clone(),
            ];
            for index in 0..8 {
                messages.push(json!({"role":"assistant", "content":"current response ".repeat(200),
                    "tool_calls":[{"id":format!("c{index}"), "type":"function", "function":{"name":"read", "arguments":"{}"}}]}));
                messages.push(json!({"role":"tool", "tool_call_id":format!("c{index}"), "content":"current evidence ".repeat(500)}));
            }
            let result = compact_tiered_impl(&messages, 1, tier, None);
            let anchor = result
                .messages
                .iter()
                .position(|message| message["content"] == "current goal")
                .unwrap();
            assert_eq!(result.messages[anchor + 1], authority);
            assert!(
                crate::prompts::estimate_message_batch_tokens(&result.messages)
                    < crate::prompts::estimate_message_batch_tokens(&messages)
            );
            astra_turn_types::validate_canonical_tool_pairing(&result.messages).unwrap();
        }
    }

    #[test]
    fn raw_budget_preserves_crossing_tool_pairs_in_both_provider_encodings() {
        for anthropic in [false, true] {
            let call = |id: &str| {
                if anthropic {
                    json!({"role":"assistant", "content":[{"type":"tool_use", "id":id, "name":"read", "input":{}}]})
                } else {
                    json!({"role":"assistant", "tool_calls":[{"id":id, "type":"function", "function":{"name":"read", "arguments":"{}"}}]})
                }
            };
            let result = |id: &str| {
                if anthropic {
                    json!({"role":"user", "content":[{"type":"tool_result", "tool_use_id":id, "content":"evidence"}]})
                } else {
                    json!({"role":"tool", "tool_call_id":id, "content":"evidence"})
                }
            };
            let messages = vec![
                json!({"role":"user", "content":"first goal"}),
                json!({"role":"assistant", "content":"obsolete answer ".repeat(1000)}),
                json!({"role":"user", "content":"current goal"}),
                call("a"),
                call("b"),
                result("a"),
                result("b"),
            ];
            let compacted =
                compact_tiered_impl(&messages, 1, CompactionTier::AggressivePrune, None);
            for message in &messages[2..] {
                assert!(
                    compacted.messages.contains(message),
                    "a crossing group and its human pivot remain closed: {:?}",
                    compacted.messages
                );
            }
        }
    }

    #[test]
    fn text_replacement_rolls_back_metadata_when_marker_cost_prevents_progress() {
        for synthetic in [None, Some(json!(false)), Some(json!({"opaque":true}))] {
            let mut message =
                json!({"role":"tool", "content":"short result", "extension":{"keep":true}});
            if let Some(value) = synthetic {
                message["_synthetic"] = value;
            }
            let before = message.clone();
            assert_eq!(
                truncate_tool_text(
                    &mut message,
                    0,
                    "a replacement longer than the result",
                    true,
                    true,
                    None,
                    (0, 0)
                )
                .tokens_freed,
                0
            );
            assert_eq!(message, before);
        }
    }

    fn reference_history() -> Vec<Value> {
        let call = |id: &str| json!({"role":"assistant", "tool_calls":[{"id":id, "type":"function", "function":{"name":"read", "arguments":"{}"}}]});
        let result = |id: &str| json!({"role":"tool", "tool_call_id":id, "content":"same evidence ".repeat(500), "_timestamp":1});
        vec![
            json!({"role":"user", "content":"session goal"}),
            call("source"),
            json!({"role":"user", "content":"current pivot"}),
            result("source"),
            json!({"role":"assistant", "content":"obsolete middle ".repeat(500)}),
            call("target"),
            result("target"),
            json!({"role":"assistant", "content":"obsolete middle ".repeat(500)}),
            json!({"role":"assistant", "content":"obsolete middle ".repeat(500)}),
            json!({"role":"assistant", "content":"recent progress"}),
            json!({"role":"assistant", "content":"recent answer"}),
        ]
    }

    #[test]
    fn typed_dedup_links_require_unique_matching_same_history_invocations() {
        let mut messages = reference_history();
        assert!(compact_duplicate_tool_outputs(&mut messages).estimated_tokens_freed > 0);
        assert_eq!(duplicate_output_targets(&messages)[3], Some(6));
        for (pointer, value) in [
            (
                "/5/tool_calls/0/function/arguments",
                json!("{\"different\":true}"),
            ),
            ("/6/provider_binding", json!("different owner")),
            ("/3/_synthetic", json!(false)),
            ("/6/tool_call_id", json!("source")),
        ] {
            let mut changed = Value::Array(messages.clone());
            if let Some(slot) = changed.pointer_mut(pointer) {
                *slot = value;
            } else {
                changed[6]["provider_binding"] = value;
            }
            assert_eq!(
                duplicate_output_targets(changed.as_array().unwrap())[3],
                None,
                "invalid link {pointer}"
            );
        }
    }

    #[test]
    fn appended_messages_do_not_change_duplicate_projection_at_the_savings_boundary() {
        use astra_turn_core::tool_result_storage as storage;

        for length in [187, 188, 189] {
            let content = "x".repeat(length);
            let pair = |id: &str, provider_id: &str| {
                let artifact =
                    storage::prepare_tool_result_for_compaction("run-1", id, "read", &content)
                        .unwrap();
                let mut result = json!({"role":"tool", "tool_call_id":id, "content":content});
                storage::mark_tool_result_run_id(&mut result, Some("run-1")).unwrap();
                storage::mark_tool_result_artifact_descriptor(
                    &mut result,
                    Some(&artifact.descriptor),
                )
                .unwrap();
                [
                    json!({"role":"assistant", "tool_calls":[{
                        "id":id, astra_turn_core::tool::args::shape::PROVIDER_TOOL_CALL_ID_FIELD:provider_id, "type":"function",
                        "function":{"name":"read", "arguments":"{}"}
                    }]}),
                    result,
                ]
            };
            let mut history = vec![json!({"role":"user", "content":"inspect"})];
            history.extend(pair("c1", "provider-1"));
            history.extend(pair("c2", "provider-2"));
            history.extend([
                json!({"role":"assistant", "content":"progress"}),
                json!({"role":"user", "content":"continue"}),
                json!({"role":"assistant", "content":"progress"}),
                json!({"role":"user", "content":"continue"}),
            ]);
            assert_eq!(history.len(), 9);
            let mut first = history.clone();
            compact_duplicate_outputs_for_request(&mut first);
            if length == 188 {
                assert_eq!(duplicate_output_reference(&first[4]), Some("c1"));
            }
            history.push(json!({"role":"assistant", "content":"more progress"}));
            compact_duplicate_outputs_for_request(&mut history);
            assert_eq!(
                &history[..first.len()],
                first.as_slice(),
                "adding a message changed a prior result of length {length}"
            );
        }
    }
}

#[cfg(test)]
mod prefix_summary_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn summarized_long_turn_continues_with_the_latest_responses_tool_round() {
        let route = "11111111-1111-4111-8111-111111111111";
        let key = astra_services::FernetTokenEncryptor::new("fixture-key").unwrap();
        let mut history =
            vec![json!({"role":"user", "content":"Fix the issue; preserve this constraint"})];
        let expired = crate::turn::wire_assembly::required_append_only_runtime_authority_message(
            "This instruction applies only to the next decision",
            crate::turn::wire_assembly::RuntimeAuthorityKind::EdgeRequiredContext,
            astra_turn_types::RuntimeAuthorityLifetime::NextAssistantDecision,
        )
        .unwrap()
        .unwrap();
        history.push(expired.clone());
        for index in 0..8 {
            let call = format!("call-{index}");
            let mut saved = json!({"connection_id":route, "model":"model", "items":[
                {"type":"reasoning", "id":format!("reason-{index}"), "content":[{"type":"reasoning_text", "text":"private state"}]},
                {"type":"function_call", "call_id":call, "name":"read_file", "arguments":"{}"}
            ]});
            crate::turn::llm::private_continuation::seal(&mut saved, &key, "owner", "session")
                .unwrap();
            history.push(json!({"role":"assistant", "content":"", "tool_calls":[{"id":call, "function":{"name":"read_file", "arguments":"{}"}}],
                astra_core::model_wire::responses::CONTINUATION_KEY:saved}));
            history.push(json!({"role":"tool", "tool_call_id":call, "content":"observed evidence ".repeat(200)}));
            if index < 7 {
                history.push(json!({"role":"assistant", "content":"Completed inspection"}));
            }
        }
        let control = crate::turn::wire_assembly::required_append_only_runtime_authority_message(
            "continue active Work",
            crate::turn::wire_assembly::RuntimeAuthorityKind::ActiveWorkAttemptStart,
            astra_turn_types::RuntimeAuthorityLifetime::CurrentUserTurn,
        )
        .unwrap()
        .unwrap();
        history.push(control.clone());
        let spill = adjust_spill_boundary_for_tool_pairs(&history, history.len() - 5);
        let summary = astra_turn_core::cloud::history_summary::history_summary_message(
            "Completed inspections and their findings".into(),
        );
        let (candidate, _) = prepare_conversation_summary(
            &history,
            spill,
            summary,
            0,
            10_000,
            None,
            Some(history.len() - 4),
        )
        .expect("a summarized completed prefix should reduce the active turn");
        assert!(candidate.messages_removed > 0);
        assert_eq!(candidate.messages[0], history[0]);
        assert_eq!(candidate.messages.last(), Some(&control));
        assert!(
            !candidate.messages.contains(&expired),
            "an expired control must not revive"
        );
        assert!(
            !candidate
                .messages
                .iter()
                .any(|message| message["tool_call_id"] == "call-0")
        );
        assert!(
            candidate
                .messages
                .iter()
                .any(|message| message["tool_call_id"] == "call-7")
        );
        astra_turn_types::validate_canonical_tool_pairing(&candidate.messages).unwrap();

        let mut proof =
            crate::turn::canonical_commit::CanonicalRewriteProof::from_materialized_admission(
                &history, "root", 1,
            );
        let permit = proof.begin(&history);
        proof.finish(permit, &candidate.messages, None);
        let (_, segments) = crate::turn::canonical_commit::canonical_commit_delta(
            &history,
            true,
            &candidate.messages,
            Some(&proof),
            false,
        )
        .unwrap()
        .unwrap();
        let mut restored = astra_turn_core::prompt_facing::sanitize_canonical_continuation_messages_with_turn_semantics(segments.concat()).unwrap();
        crate::turn::llm::private_continuation::open(
            &mut restored,
            &key,
            "owner",
            &std::collections::HashSet::from(["session".to_string()]),
            route,
            "model",
        )
        .unwrap();
        let request = astra_core::model_wire::responses::request(
            "model", &restored, None, route, false, None,
        )
        .unwrap();
        let input = request["input"].as_array().unwrap();
        assert!(input.iter().any(|item| item["id"] == "reason-7"));
        assert!(input.iter().any(|item| item["call_id"] == "call-7"));
    }
}
