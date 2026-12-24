use super::cli_config::cli_args::NativeAuthCommand;
use astra_credentials::native::{self, NativeStore};
use std::io::Write;
use std::sync::{Arc, RwLock};

#[derive(Debug)]
pub(crate) struct Binding {
    lineage: String,
    store: NativeStore,
    session: native::NativeSession,
}

static ACTIVE: RwLock<Option<Arc<Binding>>> = RwLock::new(None);

#[cfg(test)]
pub(crate) fn binding_for_test(store: NativeStore, session: native::NativeSession) -> Arc<Binding> {
    Arc::new(Binding::new(store, session))
}

#[cfg(test)]
pub(crate) struct ActiveBindingGuard(Option<Arc<Binding>>);

#[cfg(test)]
impl Drop for ActiveBindingGuard {
    fn drop(&mut self) {
        *ACTIVE.write().expect("native identity lock poisoned") = self.0.take();
    }
}

#[cfg(test)]
pub(crate) fn install_active_for_test(binding: Arc<Binding>) -> ActiveBindingGuard {
    let previous = ACTIVE
        .write()
        .expect("native identity lock poisoned")
        .replace(binding);
    ActiveBindingGuard(previous)
}

pub(crate) fn active() -> Option<Arc<Binding>> {
    ACTIVE
        .read()
        .expect("native identity lock poisoned")
        .clone()
}

fn session_profile_name(session: &native::NativeSession) -> String {
    format!(
        "moi-{}-{}",
        session.environment.key(),
        session.astra_user_id
    )
}

/// Read the identity actually published by browser exchange, before ACTIVE is rebound.
pub(crate) async fn published_owner_identity()
-> Result<(astra_services::OwnerScope, String), String> {
    let session = NativeStore::new()?.current_off_runtime().await?;
    let owner = super::cli_config::cli_utils::cli_profile_owner_scope(
        &session_profile_name(&session),
        Some(&session.astra_user_id),
    )?;
    Ok((owner, session.astra_user_id))
}

impl Binding {
    fn new(store: NativeStore, session: native::NativeSession) -> Self {
        let lineage = store.login_lineage(&session);
        Self {
            store,
            session,
            lineage,
        }
    }

    pub(crate) fn store(&self) -> native::NativeStore {
        self.store.clone()
    }

    pub(crate) fn endpoint(&self) -> &str {
        &self.session.environment.astra_url
    }

    pub(crate) fn profile_name(&self) -> String {
        session_profile_name(&self.session)
    }

    /// Identity already captured when this process bound the native session.
    /// Sending a request still validates the generation against the store.
    pub(crate) fn bound_account_id(&self) -> &str {
        &self.session.astra_user_id
    }

    fn check_identity(
        &self,
        current: native::NativeSession,
    ) -> Result<native::NativeSession, String> {
        if !current.same_owner(&self.session)
            || (current.generation != self.session.generation
                && (current.workspace_id != self.session.workspace_id
                    || current.role_id != self.session.role_id
                    || self.store.login_lineage(&current) != self.lineage))
        {
            return Err("MOI account or environment changed; restart Astra".into());
        }
        Ok(current)
    }

    /// Local identity binding does not require a usable access token.
    pub(crate) fn account_id(&self) -> Result<String, String> {
        Ok(self.check_identity(self.store.current()?)?.astra_user_id)
    }

    pub(crate) fn try_account_id(&self) -> Result<String, native::CredentialFailure> {
        self.try_snapshot().map(|session| session.astra_user_id)
    }

    pub(crate) fn try_snapshot(&self) -> Result<native::NativeSession, native::CredentialFailure> {
        self.check_identity(self.store.try_current()?)
            .map_err(|_| native::CredentialFailure::AccountChanged)
    }

    /// Verify that the checked token still belongs to this login. A concurrent
    /// rotation requires a new grant check, never delivery of the old token.
    pub(crate) async fn validate_grant(
        &self,
        token: &str,
    ) -> Result<astra_credentials::CredentialReadLease, native::AccessMiss> {
        use native::{AccessMiss, SignInStatus};
        let (session, lease) = self
            .store
            .try_current_leased()
            .map_err(|e| e.access_miss())?;
        let session = self
            .check_identity(session)
            .map_err(|_| AccessMiss::AccountChanged)?;
        if session.refresh_pending {
            drop(lease);
            return Err(match self.sign_in_status().await? {
                SignInStatus::RefreshInProgress | SignInStatus::SignedIn => {
                    AccessMiss::RefreshInProgress
                }
                SignInStatus::RefreshOutcomeUnknown => AccessMiss::RefreshOutcomeUnknown,
                SignInStatus::ReauthenticationRequired => AccessMiss::ReauthenticationRequired,
            });
        }
        if session.access_token != token {
            return Err(AccessMiss::CredentialBusy);
        }
        if !native::unix_now().is_ok_and(|now| session.expires_at > now) {
            return Err(AccessMiss::Unavailable);
        }
        Ok(lease)
    }

    pub(crate) fn snapshot(&self) -> Result<native::NativeSession, String> {
        let current = self.check_identity(self.store.current()?)?;
        if current.refresh_pending {
            return Err("MOI token rotation was interrupted; run astra login".into());
        }
        Ok(current)
    }

    /// Same identity check as [`snapshot`], without failing when a rotation is pending.
    /// The file lock runs on the blocking pool.
    pub(crate) async fn snapshot_off_runtime(&self) -> Result<native::NativeSession, String> {
        self.check_identity(self.store.current_off_runtime().await?)
    }

    pub(crate) async fn sign_in_status(&self) -> Result<native::SignInStatus, native::AccessMiss> {
        let (session, status) = self
            .store
            .status()
            .await
            .map_err(|_| native::AccessMiss::Unavailable)?;
        self.check_identity(session)
            .map_err(|_| native::AccessMiss::AccountChanged)?;
        Ok(status)
    }

    pub(crate) async fn access_token(&self) -> Result<String, native::CredentialFailure> {
        self.access_token_with_rejected(None).await
    }

    pub(crate) async fn access_token_with_rejected(
        &self,
        rejected: Option<&str>,
    ) -> Result<String, native::CredentialFailure> {
        self.access_token_with_rotation_wait(rejected, true).await
    }

    pub(crate) async fn try_access_token_with_rejected(
        &self,
        rejected: Option<&str>,
    ) -> Result<String, native::CredentialFailure> {
        self.access_token_with_rotation_wait(rejected, false).await
    }

    async fn access_token_with_rotation_wait(
        &self,
        rejected: Option<&str>,
        wait: bool,
    ) -> Result<String, native::CredentialFailure> {
        // Only an interactive Astra binding may follow a continuous login.
        // Keep the credential helper and device leases pinned to their exact
        // generation. No product request has been sent by this provider.
        let read = |generation: String| async move {
            if wait {
                self.store
                    .credential_with_rejected_token("astra", Some(&generation), rejected)
                    .await
            } else {
                self.store
                    .try_credential_with_rejected_token("astra", Some(&generation), rejected)
                    .await
            }
        };
        let credential = match read(self.session.generation.clone()).await {
            Err(native::CredentialFailure::AccountChanged) => {
                let current = if wait {
                    self.store
                        .current_off_runtime()
                        .await
                        .map_err(native::CredentialFailure::Unavailable)?
                } else {
                    self.store.try_current()?
                };
                let current = self
                    .check_identity(current)
                    .map_err(|_| native::CredentialFailure::AccountChanged)?;
                if current.generation == self.session.generation {
                    return Err(native::CredentialFailure::AccountChanged);
                }
                read(current.generation).await?
            }
            other => other?,
        };
        if credential.endpoint != self.session.environment.astra_url
            || credential.subject != self.session.subject
            || credential.environment != self.session.environment.key()
            // Workspace selection can change during the async credential read.
            || (credential.generation != self.session.generation
                && (credential.workspace_id != self.session.workspace_id
                    || credential.role_id != self.session.role_id))
        {
            return Err(native::CredentialFailure::AccountChanged);
        }
        Ok(credential.access_token)
    }
}

/// Resolve native auth before startup launches cloud work. The progress timer
/// never cancels the credential future or starts another refresh.
pub(crate) async fn startup_access_token(binding: &Binding) -> Result<String, native::AccessMiss> {
    let pending = binding.access_token();
    tokio::pin!(pending);
    let result = tokio::select! {
        biased;
        result = &mut pending => result,
        _ = tokio::time::sleep(std::time::Duration::from_secs(1)) => {
            eprintln!("Refreshing your sign-in…");
            pending.await
        }
    };
    result.map_err(|error| error.access_miss())
}

impl astra_thin_client::client::BearerProvider for Binding {
    fn token(
        &self,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<String, astra_thin_client::ThinClientError>>
                + Send
                + '_,
        >,
    > {
        Box::pin(async {
            self.access_token().await.map_err(|error| {
                astra_thin_client::ThinClientError::InvalidInput(error.to_string())
            })
        })
    }
}

/// A profile label alone cannot choose an account system. Historical identity
/// material is used only as an intent hint, never as authentication authority.
pub(crate) fn require_known_profile_intent(profile: Option<&str>) -> Result<(), String> {
    let Some(name) = profile else { return Ok(()) };
    let credentials = crate::cli::cli_config::cli_utils::credential_store()
        .load()
        .map_err(|_| "Cannot inspect the selected profile; repair its local credential file before choosing an account system")?;
    let known = credentials.profiles.get(name).is_some_and(|profile| {
        profile
            .account_id
            .as_deref()
            .is_some_and(|value| !value.is_empty())
            || profile
                .username
                .as_deref()
                .is_some_and(|value| !value.is_empty())
            || profile
                .access_token
                .as_deref()
                .is_some_and(|value| !value.is_empty())
            || profile
                .refresh_token
                .as_deref()
                .is_some_and(|value| !value.is_empty())
            || profile
                .memoria_api_key
                .as_deref()
                .is_some_and(|value| !value.is_empty())
    });
    if known {
        Ok(())
    } else {
        Err("This profile has no recorded account system. For MOI, omit --profile and run astra login. For a standalone account, explicitly run astra --profile <name> login --username <user>, register, or login --manual for Memoria. No credentials have been converted or overwritten.".into())
    }
}

/// An explicit legacy profile retains Memoria/self-hosting behavior. Without
/// one, selecting MOI is sticky, including after logout or corrupt state.
pub(crate) fn bind_process(
    base: &mut String,
    explicit_api: bool,
    legacy_profile: Option<&str>,
    login: bool,
) -> Result<Option<Arc<Binding>>, String> {
    if legacy_profile.is_some() || super::runner_terminal_auth::active().is_some() {
        return Ok(None);
    }
    let store = NativeStore::new()?;
    if !store.configured()? {
        return Ok(None);
    }
    if login {
        if !explicit_api && let Some(environment) = store.selected_environment()? {
            *base = environment.astra_url;
        }
        return Ok(None);
    }
    let session = store.current()?;
    bind_session(base, explicit_api, store, session).map(Some)
}

fn bind_session(
    base: &mut String,
    explicit_api: bool,
    store: NativeStore,
    session: native::NativeSession,
) -> Result<Arc<Binding>, String> {
    session.environment.validate()?;
    if explicit_api && base.trim_end_matches('/') != session.environment.astra_url {
        return Err("Astra endpoint differs from the MOI login; sign in there first, or select an explicit legacy --profile".into());
    }
    require_no_environment_bearer()?;
    *base = session.environment.astra_url.clone();
    let binding = Arc::new(Binding::new(store, session));
    *ACTIVE
        .write()
        .map_err(|_| "native identity lock poisoned")? = Some(binding.clone());
    Ok(binding)
}

/// Bind a caller's native login before the app server captures its owner.
/// Other names continue through the explicit legacy-profile path. Native
/// profile names contain the environment key, so a changed or logged-out MOI
/// selection must never silently fall back to a similarly named legacy login.
pub(crate) fn bind_stdio_caller_auth(
    api_url: &str,
    login: &str,
    account_id: &str,
) -> Result<(), native::AccessMiss> {
    use super::cli_config::cli_utils::{
        CliProfileIdentityAdmission, configure_cli_profile_identity, install_cli_profile_identity,
    };
    use native::AccessMiss;
    let is_native = login.strip_prefix("moi-").is_some_and(|rest| {
        let bytes = rest.as_bytes();
        bytes.len() > 65
            && bytes[..64]
                .iter()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(byte))
            && bytes[64] == b'-'
    });
    if !is_native {
        return configure_cli_profile_identity(
            Some(login),
            CliProfileIdentityAdmission::RequireBoundAccount,
        )
        .map_err(|_| AccessMiss::Unavailable);
    }
    // One typed snapshot: no blocking configured()/current() preflight and
    // no second account read between validation and identity installation.
    let store = NativeStore::new().map_err(|_| AccessMiss::Unavailable)?;
    let session = store.try_current().map_err(|e| e.access_miss())?;
    if session_profile_name(&session) != login || session.astra_user_id != account_id {
        return Err(AccessMiss::AccountChanged);
    }
    let binding = bind_session(&mut api_url.to_owned(), true, store, session)
        .map_err(|_| AccessMiss::Unavailable)?;
    install_cli_profile_identity(
        binding.profile_name(),
        Some(binding.bound_account_id().to_owned()),
    )
    .map_err(|_| AccessMiss::Unavailable)
}

/// Only called at an explicit, quiesced authentication boundary. Existing
/// transports retain their original owner binding and cannot switch account.
pub(crate) fn bind_after_login(
    api: &astra_thin_client::ThinClient,
) -> Result<astra_thin_client::ThinClient, String> {
    let mut base = api.api_origin();
    let binding = bind_process(&mut base, true, None, false)?
        .ok_or("UC login did not publish credentials")?;
    crate::cli::cli_config::cli_utils::install_cli_profile_identity(
        binding.profile_name(),
        Some(binding.account_id()?),
    )?;
    Ok(api.clone().with_bearer_provider(binding))
}

/// Check before native credential publication as well as process binding.
/// An environment bearer cannot be silently replaced by a UC login.
pub(crate) fn require_no_environment_bearer() -> Result<(), String> {
    if std::env::var_os("ASTRA_ACCESS_TOKEN").is_some() {
        return Err(
            "cannot mix ASTRA_ACCESS_TOKEN with MOI login; unset it to use MOI, or select an explicit legacy --profile"
                .into(),
        );
    }
    Ok(())
}

pub(crate) fn projected_credentials() -> Result<Option<astra_credentials::CredentialsFile>, String>
{
    let Some(binding) = active() else {
        return Ok(None);
    };
    let session = binding.check_identity(binding.store.current()?)?;
    let name = binding.profile_name();
    // Only local session metadata lives in the old profile file. Neither a
    // refresh token nor a second persisted access token is copied there.
    let metadata = astra_credentials::CredentialStore::new()
        .load()
        .map_err(|_| "cannot read local Astra session metadata")?;
    let last_session_id = metadata
        .profiles
        .get(&name)
        .and_then(|p| p.last_session_id.clone());
    let mut credentials = astra_credentials::CredentialsFile {
        current_profile: Some(name.clone()),
        ..Default::default()
    };
    credentials.profiles.insert(
        name,
        astra_credentials::Profile {
            username: Some(session.subject),
            account_id: Some(session.astra_user_id),
            // Resume metadata and account identity remain readable during
            // rotation, but the unsettled access token must not escape.
            access_token: (!session.refresh_pending).then_some(session.access_token),
            last_session_id,
            ..Default::default()
        },
    );
    Ok(Some(credentials))
}

pub(crate) async fn command(command: &NativeAuthCommand) -> Result<(), String> {
    let store = NativeStore::new()?;
    match command {
        NativeAuthCommand::Workspace { id, clear } => {
            let session = store.current()?;
            if *clear {
                let committed = store.select_workspace(&session, None)?;
                if !committed.directory_synced {
                    eprintln!(
                        "Workspace selection was cleared, but crash durability is unconfirmed."
                    );
                }
                return Ok(());
            }
            let credential = store.credential("moi", Some(&session.generation)).await?;
            let bootstrap = super::auth_flow::uc::moi_bootstrap(
                &native::http_client()?,
                &session.environment,
                &credential.access_token,
            )
            .await?;
            if bootstrap.issuer != session.environment.issuer
                || bootstrap.subject != session.subject
                || bootstrap.session_id != session.session_id
            {
                return Err("MOI workspace response identity mismatch".into());
            }
            let mut interrupt = super::auth_flow::uc::LoginInterrupt::new()?;
            super::auth_flow::uc::choose_workspace(
                &store,
                &session,
                bootstrap,
                id.as_deref(),
                &mut interrupt,
            )
            .await
        }
        NativeAuthCommand::Status { json } => {
            let configured = store.configured()?;
            let status = if !configured {
                serde_json::json!({"version": 1, "state": "not_configured"})
            } else {
                match store.status().await {
                    Ok((session, status)) => {
                        let (offline_access, last_refresh_at) = store.login_details(&session);
                        serde_json::json!({"version": 1, "state": status,
                        "environment": session.environment.key(), "issuer": session.environment.issuer,
                        "astra_url": session.environment.astra_url, "moi_url": session.environment.moi_url,
                        "subject": session.subject, "generation": session.generation, "expires_at": session.expires_at,
                        "offline_access":offline_access,"last_refresh_at":last_refresh_at,
                        "workspace_id": session.workspace_id, "role_id": session.role_id})
                    }
                    Err(error) if error == "MOI session is logged out; run astra login" => {
                        serde_json::json!({"version": 1, "state": "signed_out"})
                    }
                    Err(error) => return Err(error),
                }
            };
            super::stream::output_sink::write_stdout_line(&render_status(&status, *json))
                .map_err(|_| "cannot write native authentication status")?;
            Ok(())
        }
        NativeAuthCommand::Credential {
            target,
            output_fd,
            generation,
        } => {
            let mut pipe = credential_pipe(*output_fd)?;
            let value = store.credential(target, generation.as_deref()).await?;
            serde_json::to_writer(&mut pipe, &value).map_err(|_| "cannot write credential pipe")?;
            pipe.flush()
                .map_err(|_| "cannot flush credential pipe".into())
        }
    }
}

fn render_status(status: &serde_json::Value, json: bool) -> String {
    if json {
        return status.to_string();
    }
    match status["state"].as_str() {
        Some(
            "signed_in"
            | "refresh_in_progress"
            | "refresh_outcome_unknown"
            | "reauthentication_required",
        ) => {
            let heading = match status["state"].as_str() {
                Some("signed_in") => "Signed in to MOI.",
                Some("refresh_outcome_unknown") => {
                    "Sign-in refresh was interrupted. The next request will check whether recovery is safe."
                }
                Some("refresh_in_progress") => {
                    "Sign-in refresh is in progress. Please wait; no login is needed."
                }
                _ => "Sign-in needs to be renewed. Run astra login.",
            };
            let mut text = format!(
                "{heading}\nAccount: {}\nAstra: {}\nMOI: {}\nWorkspace: {}",
                status["subject"].as_str().unwrap_or(""),
                status["astra_url"].as_str().unwrap_or(""),
                status["moi_url"].as_str().unwrap_or(""),
                status["workspace_id"].as_str().unwrap_or("not selected"),
            );
            if let Some(granted) = status["offline_access"].as_bool() {
                text.push_str(if granted {
                    "\nOffline access: granted"
                } else {
                    "\nOffline access: not granted"
                });
            }
            if let Some(time) = status["last_refresh_at"]
                .as_i64()
                .and_then(|seconds| chrono::DateTime::from_timestamp(seconds, 0))
            {
                text.push_str(&format!(
                    "\nLast refresh: {}",
                    time.with_timezone(&chrono::Local)
                        .format("%Y-%m-%d %H:%M:%S %:z")
                ));
            }
            if status["state"] == "signed_in"
                && let Some(expiry) = status["expires_at"]
                    .as_i64()
                    .and_then(|seconds| chrono::DateTime::from_timestamp(seconds, 0))
            {
                let local = expiry.with_timezone(&chrono::Local);
                text.push_str(&format!(
                    "\nAccess token expires: {} (automatically refreshed when needed)",
                    local.format("%Y-%m-%d %H:%M:%S %:z")
                ));
            }
            text
        }
        Some("signed_out") => "Signed out of MOI. Run astra login to sign in.".into(),
        _ => "MOI sign-in is not configured. Run astra login to get started.".into(),
    }
}

#[cfg(unix)]
fn credential_pipe(fd: i32) -> Result<std::fs::File, String> {
    use std::os::fd::FromRawFd;
    if fd < 3 {
        return Err(
            "credential output requires a private inherited pipe, not standard output".into(),
        );
    }
    let mut stat = std::mem::MaybeUninit::<libc::stat>::uninit();
    // Validate the inherited descriptor before adopting a duplicate. A terminal,
    // regular file, socket or standard output can never receive credentials.
    if unsafe { libc::fstat(fd, stat.as_mut_ptr()) } != 0 {
        return Err("invalid credential pipe descriptor".into());
    }
    let stat = unsafe { stat.assume_init() };
    if stat.st_mode & libc::S_IFMT != libc::S_IFIFO {
        return Err("credential output is not a private pipe".into());
    }
    let duplicate = unsafe { libc::fcntl(fd, libc::F_DUPFD_CLOEXEC, 3) };
    if duplicate < 0 {
        return Err("cannot duplicate credential pipe".into());
    }
    Ok(unsafe { std::fs::File::from_raw_fd(duplicate) })
}

#[cfg(not(unix))]
fn credential_pipe(_: i32) -> Result<std::fs::File, String> {
    Err("native authentication supports macOS and Linux".into())
}

pub(crate) async fn logout() -> Result<(), String> {
    let committed = NativeStore::new()?.logout()?;
    if !committed.directory_synced {
        eprintln!("Sign-out is visible, but local durability after a crash is unconfirmed.");
    }
    if let Some(session) = committed.value {
        native::revoke(&session.environment, &session.refresh_token).await
            .map_err(|_| "Signed out of MOI on this device. Remote session revocation could not be confirmed.")?;
    }
    Ok(())
}

#[cfg(test)]
pub(crate) fn test_session() -> native::NativeSession {
    let issuer = "https://uc.example.test/realms/moi";
    native::NativeSession {
        environment: native::Environment {
            issuer: issuer.into(),
            astra_url: "https://astra.example.test".into(),
            moi_url: "https://moi.example.test/newmoi".into(),
            authorization_endpoint: format!("{issuer}/protocol/openid-connect/auth"),
            token_endpoint: format!("{issuer}/protocol/openid-connect/token"),
            revocation_endpoint: format!("{issuer}/protocol/openid-connect/revoke"),
            jwks_uri: format!("{issuer}/protocol/openid-connect/certs"),
        },
        generation: String::new(),
        subject: "account-a".into(),
        session_id: "session-a".into(),
        astra_user_id: "astra-a".into(),
        moi_principal_id: "moi-a".into(),
        catalog_user_id: "catalog-a".into(),
        access_token: "test-access-a".into(),
        refresh_token: "test-refresh-a".into(),
        expires_at: native::unix_now().unwrap() + 3600,
        workspace_id: None,
        role_id: None,
        refresh_pending: false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[serial_test::serial]
    fn profile_intent_requires_a_choice_without_converting_saved_credentials() {
        let _credentials = crate::tests::isolate_credentials();
        let store = crate::cli::cli_config::cli_utils::credential_store();
        assert!(require_known_profile_intent(None).is_ok());
        assert!(require_known_profile_intent(Some("new-label")).is_err());
        store
            .mutate(|file| {
                file.profiles.insert("empty".into(), Default::default());
                file.profiles.insert(
                    "existing".into(),
                    astra_credentials::Profile {
                        account_id: Some("synthetic-standalone-account".into()),
                        refresh_token: Some("synthetic-existing-refresh".into()),
                        ..Default::default()
                    },
                );
            })
            .unwrap();
        let before = std::fs::read(store.path()).unwrap();
        assert!(require_known_profile_intent(Some("empty")).is_err());
        assert!(require_known_profile_intent(Some("existing")).is_ok());
        assert_eq!(std::fs::read(store.path()).unwrap(), before);
        std::fs::write(store.path(), "invalid fixture").unwrap();
        assert!(
            require_known_profile_intent(Some("existing"))
                .unwrap_err()
                .contains("Cannot inspect")
        );
    }

    #[test]
    fn status_respects_json_and_renders_all_human_states_without_credentials() {
        for (state, expected) in [
            ("not_configured", "not configured"),
            ("signed_out", "Signed out"),
            ("signed_in", "Signed in"),
            ("refresh_in_progress", "no login is needed"),
            ("reauthentication_required", "needs to be renewed"),
        ] {
            let status = serde_json::json!({
                "version": 1, "state": state, "subject": "account-a",
                "astra_url": "https://astra.example.test", "moi_url": "https://moi.example.test",
                "workspace_id": null, "expires_at": 1_796_829_530_i64
            });
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&render_status(&status, true)).unwrap(),
                status
            );
            let human = render_status(&status, false);
            assert!(human.contains(expected), "{human}");
            assert!(!human.starts_with('{'));
            if state == "signed_in" {
                let expiry = chrono::DateTime::from_timestamp(1_796_829_530, 0)
                    .unwrap()
                    .with_timezone(&chrono::Local)
                    .format("%Y-%m-%d %H:%M:%S %:z");
                assert!(human.contains(&format!("Access token expires: {expiry}")));
                assert!(!human.contains("1796829530"));
            }
            if matches!(
                state,
                "signed_in" | "refresh_in_progress" | "reauthentication_required"
            ) {
                assert!(human.contains("Workspace: not selected"));
                assert!(human.contains("Account: account-a"));
            }
        }
    }

    fn relogin(store: &NativeStore, session: native::NativeSession) -> native::NativeSession {
        store
            .publish_login(
                session,
                &native::PublicationControl::new(std::time::Duration::from_secs(5)),
                true,
            )
            .unwrap()
            .session
    }

    #[tokio::test]
    async fn continuous_login_follows_same_owner_only() {
        let root = tempfile::tempdir().unwrap();
        let store = NativeStore::with_directory(root.path().join("auth"));
        let (session, _) = store.publish(test_session()).unwrap();
        let old = binding_for_test(store.clone(), session.clone());
        let mut next = test_session();
        next.session_id = "new-session".into();
        next.access_token = "new-access".into();
        let second = relogin(&store, next.clone());
        assert_ne!(session.generation, second.generation);
        assert_eq!(
            old.try_access_token_with_rejected(Some("test-access-a"))
                .await
                .unwrap(),
            "new-access"
        );
        assert_eq!(
            old.validate_grant("test-access-a").await.map(drop),
            Err(native::AccessMiss::CredentialBusy)
        );
        let lease = old.validate_grant("new-access").await.unwrap();
        let writer = std::fs::File::open(store.directory().join("auth.lock")).unwrap();
        assert!(matches!(
            writer.try_lock(),
            Err(std::fs::TryLockError::WouldBlock)
        ));
        drop(lease);
        writer.try_lock().unwrap();
        drop(writer);
        let second = binding_for_test(store.clone(), second);
        relogin(&store, next.clone());
        for bound in [&old, &second] {
            assert_eq!(bound.access_token().await.unwrap(), "new-access");
            assert!(bound.try_account_id().is_ok());
        }
        store.logout().unwrap();
        let fresh = relogin(&store, next.clone());
        assert!(old.access_token().await.is_err());
        assert_eq!(
            old.validate_grant("new-access").await.map(drop),
            Err(native::AccessMiss::AccountChanged)
        );
        let post_logout = binding_for_test(store.clone(), fresh);
        let mut changed = next.clone();
        changed.moi_principal_id = "different".into();
        relogin(&store, changed);
        relogin(&store, next);
        assert!(post_logout.access_token().await.is_err());
    }

    #[tokio::test]
    async fn continuous_login_cannot_retarget_workspace_or_helpers() {
        let root = tempfile::tempdir().unwrap();
        let store = NativeStore::with_directory(root.path().join("auth"));
        let (session, _) = store.publish(test_session()).unwrap();
        let old = binding_for_test(store.clone(), session.clone());
        let next = relogin(&store, test_session());
        assert_eq!(
            store
                .credential("moi", Some(&session.generation))
                .await
                .unwrap_err(),
            native::CredentialFailure::AccountChanged
        );
        store.select_workspace(&next, Some("different")).unwrap();
        assert_eq!(
            old.access_token().await.unwrap_err(),
            native::CredentialFailure::AccountChanged
        );
        assert!(old.snapshot().is_err());
    }

    #[tokio::test]
    async fn login_rebinding_does_not_retarget_existing_bearer_provider() {
        let root = tempfile::tempdir().unwrap();
        let store = NativeStore::with_directory(root.path().join("auth"));
        let original = test_session();
        let (session, _) = store.publish(original.clone()).unwrap();
        let old = Binding::new(store.clone(), session);
        assert_eq!(old.access_token().await.unwrap(), "test-access-a");
        let mut next = original;
        next.subject = "account-b".into();
        next.astra_user_id = "astra-b".into();
        next.access_token = "test-access-b".into();
        let (session, _) = store.publish(next).unwrap();
        let new = Binding::new(store, session);
        assert!(old.snapshot().is_err());
        assert!(old.account_id().is_err());
        assert!(old.access_token().await.is_err());
        assert_eq!(
            old.sign_in_status().await,
            Err(native::AccessMiss::AccountChanged)
        );
        assert_eq!(
            new.sign_in_status().await,
            Ok(native::SignInStatus::SignedIn)
        );
        assert_eq!(new.access_token().await.unwrap(), "test-access-b");
        assert_ne!(old.profile_name(), new.profile_name());
    }

    #[tokio::test]
    async fn startup_identity_accepts_pending_but_credentials_wait_for_settlement() {
        const CHILD: &str = "ASTRA_PENDING_STARTUP_TEST";
        if std::env::var_os(CHILD).is_none() {
            let result = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "cli::native_auth::tests::startup_identity_accepts_pending_but_credentials_wait_for_settlement", "--nocapture"])
                .env(CHILD, "1").output().unwrap();
            assert!(
                result.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&result.stdout),
                String::from_utf8_lossy(&result.stderr)
            );
            return;
        }
        let _home = crate::test_utils::HomeGuard::temp();
        let _credentials = crate::test_utils::isolate_credentials();
        use fs2::FileExt;
        let root = tempfile::tempdir().unwrap();
        let store = NativeStore::with_directory(root.path().join("auth"));
        let (session, _) = store.publish(test_session()).unwrap();
        let path = root.path().join("auth/auth.json");
        let lock_path = root
            .path()
            .join(format!("auth/refresh-{}.lock", session.environment.key()));
        #[cfg(unix)]
        use std::os::unix::fs::OpenOptionsExt;
        let mut options = std::fs::OpenOptions::new();
        options.create(true).truncate(false).write(true);
        #[cfg(unix)]
        options.mode(0o600);
        let lock = options.open(lock_path).unwrap();
        lock.lock_exclusive().unwrap();
        let mut state: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        state["sessions"][session.environment.key()]["refresh_pending"] = true.into();
        std::fs::write(&path, serde_json::to_vec(&state).unwrap()).unwrap();
        let binding = Arc::new(Binding::new(store, session));
        let _active = install_active_for_test(binding.clone());
        use crate::cli::cli_config::cli_utils::{self, CliProfileIdentityAdmission};
        cli_utils::configure_cli_profile_identity(
            None,
            CliProfileIdentityAdmission::RequireBoundAccount,
        )
        .unwrap();
        assert!(
            cli_utils::cli_owner_auth_snapshot()
                .native_binding
                .is_some()
        );
        let last_session = uuid::Uuid::new_v4().to_string();
        let mut metadata = astra_credentials::CredentialsFile::default();
        metadata.profiles.insert(
            binding.profile_name(),
            astra_credentials::Profile {
                last_session_id: Some(last_session.clone()),
                ..Default::default()
            },
        );
        cli_utils::save_credentials(&metadata).unwrap();
        let projection = projected_credentials().unwrap().unwrap();
        assert!(
            projection.profiles[&binding.profile_name()]
                .access_token
                .is_none()
        );
        assert_eq!(
            projection.profiles[&binding.profile_name()]
                .username
                .as_deref(),
            Some("account-a")
        );
        assert_eq!(cli_utils::stored_last_session_id(None), Some(last_session));
        assert_eq!(binding.account_id().unwrap(), "astra-a");
        assert!(
            binding.snapshot().is_err(),
            "pending must not expose an access token"
        );
        let pending = startup_access_token(&binding);
        tokio::pin!(pending);
        // The progress threshold must not cancel/restart the credential future.
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(1100), &mut pending)
                .await
                .is_err()
        );
        state["sessions"][binding.session.environment.key()]["refresh_pending"] = false.into();
        state["sessions"][binding.session.environment.key()]["access_token"] =
            "settled-access".into();
        std::fs::write(&path, serde_json::to_vec(&state).unwrap()).unwrap();
        FileExt::unlock(&lock).unwrap();
        assert_eq!(pending.await.unwrap(), "settled-access");

        state["sessions"][binding.session.environment.key()]["refresh_pending"] = true.into();
        std::fs::write(&path, serde_json::to_vec(&state).unwrap()).unwrap();
        assert_eq!(
            binding.access_token().await.unwrap_err(),
            native::CredentialFailure::RotationInterrupted
        );
        assert_eq!(
            startup_access_token(&binding).await.unwrap_err(),
            native::AccessMiss::ReauthenticationRequired
        );
    }

    #[tokio::test]
    async fn cloud_sync_native_credentials_remain_bound_to_the_selected_origin() {
        // Native process authority is global. Exercise it in a fresh process so
        // unrelated legacy tests never observe this synthetic login.
        const CHILD: &str = "ASTRA_NATIVE_CLOUD_BINDING_TEST";
        if std::env::var_os(CHILD).is_none() {
            let result = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "cli::native_auth::tests::cloud_sync_native_credentials_remain_bound_to_the_selected_origin", "--nocapture"])
                .env(CHILD, "1").output().unwrap();
            assert!(
                result.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&result.stdout),
                String::from_utf8_lossy(&result.stderr)
            );
            return;
        }
        use wiremock::{
            Mock, MockServer, ResponseTemplate,
            matchers::{header, path},
        };
        let selected = MockServer::start().await;
        let foreign = MockServer::start().await;
        let root = tempfile::tempdir().unwrap();
        let _home = crate::test_utils::HomeGuard::temp();
        // This child runs exactly one test and restores no shared parent state.
        unsafe {
            std::env::set_var("MOI_AUTH_DIR", root.path().join("auth"));
            std::env::set_var("ASTRA_API_URL", foreign.uri());
        }
        let _legacy_token = crate::test_utils::ProcessEnvGuard::remove("ASTRA_ACCESS_TOKEN");
        let issuer = "https://uc.example.test/realms/moi";
        let store = NativeStore::new().unwrap();
        let (session, _) = store
            .publish(native::NativeSession {
                environment: native::Environment {
                    issuer: issuer.into(),
                    astra_url: selected.uri(),
                    moi_url: "https://moi.example.test/newmoi".into(),
                    authorization_endpoint: format!("{issuer}/protocol/openid-connect/auth"),
                    token_endpoint: format!("{issuer}/protocol/openid-connect/token"),
                    revocation_endpoint: format!("{issuer}/protocol/openid-connect/revoke"),
                    jwks_uri: format!("{issuer}/protocol/openid-connect/certs"),
                },
                generation: String::new(),
                subject: "account-a".into(),
                session_id: "session-a".into(),
                astra_user_id: "astra-a".into(),
                moi_principal_id: "moi-a".into(),
                catalog_user_id: "catalog-a".into(),
                access_token: "synthetic-access".into(),
                refresh_token: "synthetic-refresh".into(),
                expires_at: native::unix_now().unwrap() + 3600,
                workspace_id: None,
                role_id: None,
                refresh_pending: false,
            })
            .unwrap();
        let mut base = selected.uri();
        let binding = bind_process(&mut base, true, None, false).unwrap().unwrap();
        crate::cli::cli_config::cli_utils::install_cli_profile_identity(
            binding.profile_name(),
            Some(session.astra_user_id.clone()),
        )
        .unwrap();
        // A catalog 401 must not refresh an unrelated legacy profile against
        // the selected UC server. Reuse this isolated process/binding fixture.
        {
            use crate::cli::cli_config::cli_utils::{Profile, credential_store, save_credentials};
            let mut credentials = credential_store().load().unwrap();
            credentials.profiles.insert(
                "legacy-refresh-test".into(),
                Profile {
                    access_token: Some("legacy-access".into()),
                    refresh_token: Some("legacy-refresh".into()),
                    ..Default::default()
                },
            );
            save_credentials(&credentials).unwrap();
            assert_eq!(
                credential_store().load().unwrap().profiles["legacy-refresh-test"]
                    .refresh_token
                    .as_deref(),
                Some("legacy-refresh")
            );
            Mock::given(path("/auth/refresh"))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "user_id": "wrong-identity", "access_token": "wrong-access", "refresh_token": "wrong-refresh"
                })))
                .expect(0).mount(&selected).await;
            let api = astra_thin_client::ThinClient::new(&selected.uri(), None).unwrap();
            assert!(
                !crate::cli::session::session_runtime::attempt_token_refresh(
                    &api,
                    Some("legacy-refresh-test")
                )
                .await
            );
            assert_eq!(binding.access_token().await.unwrap(), "synthetic-access");
            assert_eq!(
                credential_store().load().unwrap().profiles["legacy-refresh-test"]
                    .refresh_token
                    .as_deref(),
                Some("legacy-refresh")
            );
        }
        Mock::given(path("/preferences"))
            .and(header("Authorization", "Bearer synthetic-access"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({"preferences":[]})),
            )
            .expect(2)
            .mount(&selected)
            .await;
        assert!(
            crate::cli::cloud_sync::try_cloud_pull(&binding.profile_name())
                .await
                .cloud_reachable
        );
        let snapshot = crate::cli::cli_config::cli_utils::cli_owner_auth_snapshot();
        assert_eq!(
            snapshot.native_binding.as_ref().unwrap().endpoint(),
            selected.uri()
        );
        assert!(snapshot.access_token().await.is_none());
        Mock::given(path("/memory/health"))
            .and(header("Authorization", "Bearer synthetic-access"))
            .respond_with(ResponseTemplate::new(200).set_body_string("memory ready"))
            .expect(2)
            .mount(&selected)
            .await;
        let memory_api = astra_thin_client::ThinClient::new(&selected.uri(), None).unwrap();
        let memory_auth =
            crate::cli::session::session_runtime::AdmittedAuth::Owner(snapshot.clone());
        assert_eq!(
            crate::cli::slash::slash_memory::load_memory_health(&memory_api, &memory_auth)
                .await
                .unwrap(),
            "memory ready"
        );
        let _no_env = crate::test_utils::ProcessEnvGuard::remove("ASTRA_API_URL");
        assert_eq!(
            crate::cli::slash::slash_memory::load_memory_health(&memory_api, &memory_auth)
                .await
                .unwrap(),
            "memory ready"
        );
        // Native memory requests must not follow even a same-origin redirect.
        Mock::given(path("/memory/health"))
            .respond_with(
                ResponseTemplate::new(307)
                    .insert_header("Location", format!("{}/memory/redirected", selected.uri())),
            )
            .with_priority(1)
            .expect(1)
            .mount(&selected)
            .await;
        assert!(
            crate::cli::slash::slash_memory::load_memory_health(&memory_api, &memory_auth)
                .await
                .is_err()
        );
        assert!(
            !selected
                .received_requests()
                .await
                .unwrap()
                .iter()
                .any(|request| request.url.path() == "/memory/redirected")
        );
        assert!(
            crate::cli::cloud_sync::try_cloud_pull(&binding.profile_name())
                .await
                .cloud_reachable
        );
        assert!(
            crate::cli::preferences_client::pull_all_preferences(
                &foreign.uri(),
                Some("synthetic-access")
            )
            .await
            .is_err()
        );
        store.logout().unwrap();
        assert!(
            crate::cli::slash::slash_memory::load_memory_health(&memory_api, &memory_auth)
                .await
                .is_err()
        );
        assert!(
            snapshot
                .native_binding
                .unwrap()
                .access_token()
                .await
                .is_err()
        );
        assert!(
            !crate::cli::cloud_sync::try_cloud_pull(&binding.profile_name())
                .await
                .cloud_reachable
        );
        assert!(foreign.received_requests().await.unwrap().is_empty());
    }
}
