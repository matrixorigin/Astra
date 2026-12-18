use once_cell::sync::OnceCell;

/// Executor identity for the live CLI boundary (§5.5 `edge_executor_id`).
///
/// The materialization remains part of the binding, while the process suffix
/// prevents two TUI processes in one checkout from replacing each other's Edge
/// socket. `ASTRA_EDGE_EXECUTOR_ID` remains the explicit stable label override.
/// Cache only a successful registration identity. A failed local setup can
/// be repaired while the same CLI or app server is still running.
static EDGE_EXECUTOR_INSTANCE_ID: OnceCell<String> = OnceCell::new();

pub(crate) fn edge_executor_instance_id() -> &'static str {
    try_edge_executor_instance_id_typed().unwrap_or_default()
}

pub(crate) fn try_edge_executor_instance_id() -> Result<&'static str, String> {
    try_edge_executor_instance_id_typed().map_err(String::from)
}

/// Turn-admission form of [`try_edge_executor_instance_id`]. A producer-owned
/// failure code is carried as a typed classification instead of letting the
/// generic text classifier guess (a stale checkout binding is a local
/// workspace problem, not an authentication failure).
pub(crate) fn try_edge_executor_instance_id_classified()
-> Result<&'static str, astra_core::ClassifiedError> {
    try_edge_executor_instance_id_typed().map_err(|error| classify_materialization_error(&error))
}

pub(crate) fn try_edge_executor_instance_id_typed()
-> Result<&'static str, astra_runtime_env::MaterializationIdError> {
    EDGE_EXECUTOR_INSTANCE_ID
        .get_or_try_init(resolve_edge_executor_instance_id)
        .map(String::as_str)
}

fn classify_materialization_error(
    error: &astra_runtime_env::MaterializationIdError,
) -> astra_core::ClassifiedError {
    match error.code() {
        Some(code @ astra_runtime_env::WORKSPACE_CHECKOUT_BINDING_MISMATCH) => {
            astra_core::ClassifiedError::new(
                astra_core::ErrorKind::ToolUnavailable,
                error.message(),
            )
            .with_details_json(
                serde_json::json!({
                    "code": code,
                    "retryable": false,
                })
                .to_string(),
            )
        }
        _ => astra_core::ClassifiedError::from(error.message().to_owned()),
    }
}

fn resolve_edge_executor_instance_id() -> Result<String, astra_runtime_env::MaterializationIdError>
{
    if let Ok(id) = std::env::var("ASTRA_EDGE_EXECUTOR_ID") {
        let id = id.trim();
        if id.is_empty() {
            return Err(String::from("ASTRA_EDGE_EXECUTOR_ID must not be empty").into());
        }
        if !astra_runtime_env::is_valid_provider_id(id) {
            return Err(
                format!("ASTRA_EDGE_EXECUTOR_ID is not a valid executor identity: {id}").into(),
            );
        }
        return Ok(id.to_string());
    }
    default_materialization_executor_id()
}

fn default_materialization_executor_id() -> Result<String, astra_runtime_env::MaterializationIdError>
{
    let workspace = std::env::current_dir()
        .map_err(|error| format!("failed to resolve the CLI workspace directory: {error}"))?;
    let materialization_id =
        astra_runtime_env::load_or_create_materialization_id_classified(&workspace)?;
    Ok(materialization_executor_id(&materialization_id))
}

fn materialization_executor_id(materialization_id: &str) -> String {
    format!(
        "edge-materialization-{materialization_id}-process-{}",
        std::process::id()
    )
}

#[cfg(test)]
mod tests {
    #[cfg(unix)]
    #[test]
    fn executor_identity_recovers_after_local_state_repair() {
        use crate::test_utils::{ProcessEnvGuard, run_home_fixture};
        const HOME: &str = "ASTRA_TEST_EXECUTOR_ID_HOME";
        let Some(home) = std::env::var_os(HOME).map(std::path::PathBuf::from) else {
            // Isolate both the process-wide cache and the canonical device root.
            let home = tempfile::tempdir().unwrap();
            run_home_fixture(
                "cli::chat_stream::edge_executor::tests::executor_identity_recovers_after_local_state_repair",
                HOME,
                home.path(),
                home.path(),
            );
            return;
        };
        let _id = ProcessEnvGuard::remove("ASTRA_EDGE_EXECUTOR_ID");
        let _cache = ProcessEnvGuard::remove("ASTRA_LOCAL_STATE_ROOT");
        let root = home.join(".astra");
        assert_eq!(root, astra_core::local_state::default_local_state_root());
        std::fs::create_dir(&root).unwrap();
        let blocked = root.join("edge-materializations");
        std::fs::write(&blocked, "not a directory").unwrap();
        assert!(super::try_edge_executor_instance_id().is_err());
        std::fs::remove_file(&blocked).unwrap();

        let id = super::try_edge_executor_instance_id().unwrap();
        assert!(!id.is_empty());
        std::fs::rename(&blocked, root.join("saved")).unwrap();
        assert_eq!(super::edge_executor_instance_id(), id);
        assert!(!blocked.exists(), "a successful identity must stay cached");
    }

    #[test]
    fn checkout_binding_mismatch_is_a_typed_workspace_error_not_auth() {
        let message = "workspace checkout binding '/state/x.checkout' does not match its canonical identity. \
            This workspace needs to be rebound; keep device.id and login credentials.";
        // The generic text classifier would call this auth (#1341).
        assert_eq!(
            astra_core::classify_tool_output(message),
            astra_core::ErrorKind::Auth
        );
        let base = astra_runtime_env::MaterializationIdError::from(message.to_owned());
        assert_eq!(base.code(), None);
        assert_eq!(
            super::classify_materialization_error(&base).kind,
            astra_core::ErrorKind::Auth,
            "uncoded failures keep the existing classification"
        );

        let coded = astra_runtime_env::MaterializationIdError::checkout_binding_mismatch(message);
        let classified = super::classify_materialization_error(&coded);
        assert_eq!(classified.kind, astra_core::ErrorKind::ToolUnavailable);
        assert_eq!(classified.message, message);
        let details: serde_json::Value =
            serde_json::from_str(classified.details_json.as_deref().unwrap()).unwrap();
        assert_eq!(
            details["code"],
            astra_runtime_env::WORKSPACE_CHECKOUT_BINDING_MISMATCH
        );
        assert_eq!(details["retryable"], false);
    }

    #[test]
    fn materialization_executor_id_is_process_scoped_and_namespaced() {
        let first = super::materialization_executor_id("materialization-test");
        let second = super::materialization_executor_id("materialization-test");
        assert_eq!(first, second);
        assert!(first.starts_with("edge-materialization-"));
        assert!(first.ends_with(&format!("-process-{}", std::process::id())));
    }
}
