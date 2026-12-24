//! Context pipeline integration tests (Phase 3).
//!
//! These tests exercise the compression / trace modules at the
//! *pipeline* seam — i.e. with inputs shaped like real tool_result payloads
//! that the runtime actually produces, verifying the contracts documented in
//! `plan-context-cache.md`:
//!
//!   * `cp-compression-roundtrip` — oversized JSON / listing / raw blobs
//!     compress to within budget, preserve structure, carry the marker
//!   * `cp-oversized-single-message` — 500K raw content flows through
//!     sanitize + compress + truncate within the applicable tool budget
//!   * `cp-context-assembly-trace-serialize` — full trace struct round-trips
//!     through JSON preserving all documented fields

use astra_turn_core::context_assembly_trace::{
    ContextAssemblyTrace, ContextAssemblyTraceBuilder, SystemPromptBreakdown, TokenBudgetTrace,
    TraceAggregation,
};
use astra_turn_core::tool_result_compression::{
    COMPRESSION_MARKER, DEFAULT_COMPRESSION_BUDGET_CHARS, compress_result_for_context,
    compress_with_default_budget,
};
use astra_turn_core::tool_result_sanitize::{MAX_TOOL_RESULT_CHARS, tool_result_content_for_model};
use serde_json::{Value, json};

// ─── cp-compression-roundtrip ─────────────────────────────────────────────

#[test]
fn json_array_compression_preserves_head_tail_and_elides_middle() {
    let arr: Vec<Value> = (0..500)
        .map(|i| json!({"i": i, "pad": "x".repeat(200)}))
        .collect();
    let content = serde_json::to_string(&arr).unwrap();
    assert!(content.len() > DEFAULT_COMPRESSION_BUDGET_CHARS);

    let out = compress_with_default_budget("grep", &content);
    assert!(out.contains(COMPRESSION_MARKER), "marker missing in output");
    // head item 0 and tail item 499 should both survive
    assert!(out.contains("\"i\":0"), "head item missing");
    assert!(out.contains("\"i\":499"), "tail item missing");
    // middle items should not all survive
    assert!(
        !out.contains("\"i\":250"),
        "middle item leaked: compression failed"
    );
}

#[test]
fn line_listing_compression_keeps_head_and_tail() {
    let mut content = String::new();
    for i in 0..2000 {
        content.push_str(&format!("line-{i:04}\n"));
    }
    assert!(content.len() > DEFAULT_COMPRESSION_BUDGET_CHARS);

    let out = compress_with_default_budget("grep", &content);
    assert!(out.contains(COMPRESSION_MARKER));
    assert!(out.contains("line-0000"), "first line should be preserved");
    assert!(out.contains("line-1999"), "last line should be preserved");
    assert!(!out.contains("line-1000"), "middle line should be elided");
}

#[test]
fn noop_when_within_budget() {
    let content = "already small";
    let out = compress_result_for_context("any", content, DEFAULT_COMPRESSION_BUDGET_CHARS);
    assert_eq!(out, content);
    assert!(!out.contains(COMPRESSION_MARKER));
}

#[test]
fn fallback_head_tail_for_opaque_blob() {
    // Single-line base64-like blob: not JSON, not line listing.
    let content: String = "Z".repeat(60_000);
    let out = compress_with_default_budget("read_file", &content);
    assert!(
        out.len() < content.len(),
        "fallback compression did not shrink blob"
    );
    assert!(out.contains(COMPRESSION_MARKER), "fallback missing marker");
}

#[test]
fn json_object_compression_carries_marker_and_preserves_stable_keys() {
    let mut obj = serde_json::Map::new();
    for i in 0..80 {
        obj.insert(
            format!("key_{i:02}"),
            json!({"idx": i, "pad": "x".repeat(300)}),
        );
    }
    let content = Value::Object(obj).to_string();
    assert!(content.len() > DEFAULT_COMPRESSION_BUDGET_CHARS);

    let out = compress_with_default_budget("tool_search", &content);
    assert!(
        out.contains(COMPRESSION_MARKER.trim_start()),
        "object compression must carry marker: {out}"
    );
    assert!(out.contains("key_00"), "first stable key should survive");
    assert!(out.contains("key_11"), "key budget boundary should survive");
    assert!(
        !out.contains("key_79"),
        "tail keys should be summarized, not leaked"
    );
}

#[test]
fn fallback_compression_preserves_utf8_boundaries() {
    let content = format!("{}{}{}", "头".repeat(3_000), "MIDDLE", "🚀".repeat(3_000));
    assert!(content.len() > DEFAULT_COMPRESSION_BUDGET_CHARS);

    let out = compress_with_default_budget("read_file", &content);
    assert!(out.contains(COMPRESSION_MARKER));
    assert!(out.starts_with('头'), "head unicode content should survive");
    assert!(out.ends_with('🚀'), "tail unicode content should survive");
    assert!(
        !out.contains("MIDDLE"),
        "middle sentinel should be elided by fallback compression"
    );
}

// ─── cp-oversized-single-message ──────────────────────────────────────────

#[test]
fn sanitize_then_compress_for_500k_payload_fits_max() {
    let raw = "A".repeat(500_000);
    for (tool, limit) in [
        (
            "read_file",
            astra_core::runtime_limits::MAX_READ_FILE_RESULT_CHARS,
        ),
        (
            "grep",
            astra_core::runtime_limits::SEARCH_RESULT_INLINE_CHARS,
        ),
        (
            "glob",
            astra_core::runtime_limits::SEARCH_RESULT_INLINE_CHARS,
        ),
        ("other", MAX_TOOL_RESULT_CHARS),
    ] {
        let sanitized = tool_result_content_for_model(tool, &raw);
        assert!(
            sanitized.chars().count() <= limit,
            "{tool} exceeded {limit}"
        );
        let compressed = compress_with_default_budget(tool, &sanitized);
        assert!(compressed.chars().count() <= sanitized.chars().count());
    }
}

#[test]
fn shell_projection_preserves_fitting_output_and_bounds_utf8_in_bytes() {
    use astra_core::runtime_limits::SHELL_INLINE_BYTES;

    let exact = "🦀".repeat(SHELL_INLINE_BYTES / 4);
    for tool in ["bash", "powershell"] {
        assert_eq!(tool_result_content_for_model(tool, &exact), exact);
        for body in ["A".repeat(500_000), "测".repeat(16_000)] {
            let output = tool_result_content_for_model(tool, &format!("HEAD{body}TAIL"));
            assert!(
                output.len() <= SHELL_INLINE_BYTES,
                "{tool} exceeded byte budget"
            );
            assert!(output.starts_with("HEAD") && output.ends_with("TAIL"));
            assert!(output.contains("[output truncated]"));
            assert_eq!(tool_result_content_for_model(tool, &output), output);
        }
    }
}

// ─── cp-context-assembly-trace-serialize ──────────────────────────────────

#[test]
fn trace_builder_round_trips_through_json_preserving_fields() {
    let trace = ContextAssemblyTraceBuilder::new("turn-abc", "sess-xyz")
        .with_system_prompt(SystemPromptBreakdown {
            total_tokens: 1234,
            ..Default::default()
        })
        .with_token_budget(TokenBudgetTrace {
            history_tokens: 4096,
            memory_tokens: 256,
            tool_schema_tokens: 512,
            compression_triggered: true,
            ..Default::default()
        })
        .build();

    let json_str = serde_json::to_string(&trace).expect("trace must serialise");
    let back: ContextAssemblyTrace =
        serde_json::from_str(&json_str).expect("trace must round-trip");

    assert_eq!(back.turn_id, "turn-abc");
    assert_eq!(back.session_id, "sess-xyz");
    assert_eq!(back.system_prompt.total_tokens, 1234);
    assert_eq!(back.token_budget.history_tokens, 4096);
    assert_eq!(back.token_budget.memory_tokens, 256);
    assert_eq!(back.token_budget.tool_schema_tokens, 512);
    assert!(back.token_budget.compression_triggered);
}

#[test]
fn trace_aggregation_computes_averages_and_compression_rate() {
    let mut traces = Vec::new();
    for i in 0..4 {
        let t = ContextAssemblyTraceBuilder::new(format!("t{i}"), "s")
            .with_system_prompt(SystemPromptBreakdown {
                total_tokens: 1000,
                ..Default::default()
            })
            .with_token_budget(TokenBudgetTrace {
                history_tokens: 500 + i as u32 * 100,
                // Odd turns triggered compression.
                compression_triggered: i % 2 == 1,
                ..Default::default()
            })
            .build();
        traces.push(t);
    }

    let agg = TraceAggregation::from_traces(&traces);
    assert_eq!(agg.turn_count, 4);
    assert!((agg.avg_system_prompt_tokens - 1000.0).abs() < f64::EPSILON);
    // (500 + 600 + 700 + 800) / 4 = 650
    assert!((agg.avg_history_tokens - 650.0).abs() < f64::EPSILON);
    // 2 of 4 triggered → 0.5
    assert!((agg.compression_trigger_rate - 0.5).abs() < f64::EPSILON);
}

#[test]
fn empty_trace_aggregation_is_default() {
    let agg = TraceAggregation::from_traces(&[]);
    assert_eq!(agg.turn_count, 0);
    assert_eq!(agg.avg_history_tokens, 0.0);
    assert_eq!(agg.compression_trigger_rate, 0.0);
}
