//! Non-Unix predicate for the Unix-only `run_script` RPC bridge.
//!
//! Shared execution paths can ask whether they are nested in an RPC dispatch
//! without requiring the RPC server itself to exist on every platform.

/// Returns whether the current tool call is nested in a `run_script` RPC dispatch.
///
/// This is always `false` on non-Unix platforms, where the RPC bridge is
/// unavailable and shared execution paths must use their normal local path.
pub fn is_run_script_rpc_dispatch() -> bool {
    false
}
