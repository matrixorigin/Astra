use astra_runtime_env::MaterializationIdError;
use std::sync::{Mutex, OnceLock, Weak};
use tokio::sync::OnceCell;

/// Executor identity for the live CLI boundary (§5.5 `edge_executor_id`).
///
/// The materialization remains part of the binding, while the process suffix
/// prevents two TUI processes in one checkout from replacing each other's Edge
/// socket. `ASTRA_EDGE_EXECUTOR_ID` remains the explicit stable label override.
/// Cache only a successful registration identity. A failed local setup can
/// be repaired while the same CLI or app server is still running.
static EDGE_EXECUTOR_INSTANCE_ID: OnceLock<String> = OnceLock::new();

type IdentityResult = Result<&'static str, MaterializationIdError>;

/// Share a failed attempt only with concurrent callers. Once they leave, the
/// next request can immediately retry after a local repair.
static INITIALIZING: Mutex<Weak<OnceCell<IdentityResult>>> = Mutex::new(Weak::new());

pub(crate) async fn try_edge_executor_instance_id_typed() -> IdentityResult {
    if let Some(id) = EDGE_EXECUTOR_INSTANCE_ID.get() {
        return Ok(id);
    }
    let attempt = {
        let mut pending = INITIALIZING.lock().unwrap_or_else(|e| e.into_inner());
        pending.upgrade().unwrap_or_else(|| {
            let cell = std::sync::Arc::new(OnceCell::new());
            *pending = std::sync::Arc::downgrade(&cell);
            cell
        })
    };
    attempt
        .get_or_init(|| async {
            if let Some(id) = EDGE_EXECUTOR_INSTANCE_ID.get() {
                return Ok(id.as_str());
            }
            let id = blocking_identity(resolve_edge_executor_instance_id).await?;
            Ok(EDGE_EXECUTOR_INSTANCE_ID.get_or_init(|| id).as_str())
        })
        .await
        .clone()
}

async fn blocking_identity(
    resolve: impl FnOnce() -> Result<String, MaterializationIdError> + Send + 'static,
) -> Result<String, MaterializationIdError> {
    tokio::task::spawn_blocking(resolve)
        .await
        .map_err(|e| format!("Local workspace identity task failed: {e}"))?
}

/// Unlike the process ID, each advertised worktree needs a current binding.
pub(crate) async fn workspace_identity(
    root: &std::path::Path,
) -> Result<String, MaterializationIdError> {
    let root = root.to_owned();
    blocking_identity(move || {
        astra_runtime_env::load_or_create_materialization_id_classified(&root)
    })
    .await
}

pub(crate) async fn try_edge_executor_instance_id_classified()
-> Result<&'static str, astra_core::ClassifiedError> {
    try_edge_executor_instance_id_typed()
        .await
        .map_err(|error| classify_materialization_error(&error))
}

fn classify_materialization_error(error: &MaterializationIdError) -> astra_core::ClassifiedError {
    astra_core::ClassifiedError::new(astra_core::ErrorKind::ToolUnavailable, error.message())
        .with_details_json(
            serde_json::json!({"code": error.code(), "retryable": false}).to_string(),
        )
}

fn resolve_edge_executor_instance_id() -> Result<String, MaterializationIdError> {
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

fn default_materialization_executor_id() -> Result<String, MaterializationIdError> {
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
    #[tokio::test]
    async fn executor_identity_recovers_after_local_state_repair() {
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
        use std::os::unix::fs::PermissionsExt;
        std::fs::create_dir(&blocked).unwrap();
        std::fs::set_permissions(&blocked, std::fs::Permissions::from_mode(0o500)).unwrap();
        // A privileged test process can write a read-only directory.
        if std::fs::File::create(blocked.join("probe")).is_err() {
            let (first, concurrent) = tokio::join!(
                super::try_edge_executor_instance_id_classified(),
                super::try_edge_executor_instance_id_typed(),
            );
            let error = first.unwrap_err();
            assert_eq!(error.kind, astra_core::ErrorKind::ToolUnavailable);
            assert_eq!(error.message, concurrent.unwrap_err().message());
            assert!(error.message.contains("after 3 attempt(s)"), "{error:?}");
            assert!(
                error
                    .message
                    .contains(&format!("raw_os_error=Some({})", libc::EACCES))
            );
        }
        std::fs::set_permissions(&blocked, std::fs::Permissions::from_mode(0o700)).unwrap();
        let id = super::try_edge_executor_instance_id_typed().await.unwrap();
        assert!(!id.is_empty());
        std::fs::rename(&blocked, root.join("saved")).unwrap();
        assert_eq!(
            super::try_edge_executor_instance_id_typed().await.unwrap(),
            id
        );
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
        let base = astra_runtime_env::MaterializationIdError::from("Permission denied".to_owned());
        let classified = super::classify_materialization_error(&base);
        assert_eq!(classified.kind, astra_core::ErrorKind::ToolUnavailable);
        assert_eq!(
            base.code(),
            astra_runtime_env::WORKSPACE_IDENTITY_UNAVAILABLE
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
