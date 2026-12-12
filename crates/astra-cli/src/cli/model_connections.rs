//! Browser UX for provider linking. Astra Server owns the OAuth verifier and
//! token exchange; the CLI holds only a short-lived callback and Astra bearer.
use crate::cli::cli_config::{cli_args::ModelConnectArgs, cli_utils::map_thin_err};
use astra_thin_client::ThinClient;
use axum::{
    Router,
    extract::{RawQuery, State},
    http::StatusCode,
    response::Html,
    routing::get,
};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

pub const CONNECTIONS: &str = "/me/model-connections";
const AUTHORIZATIONS: &str = "/me/model-connections/chatgpt/authorizations";

pub fn connection_path(id: &str, action: &str) -> Result<String, String> {
    let id = uuid::Uuid::parse_str(id).map_err(|_| "Use the exact model connection UUID")?;
    Ok(format!("{CONNECTIONS}/{id}/{action}"))
}

#[derive(Clone)]
struct Callback {
    state: String,
    sender: Arc<Mutex<Option<oneshot::Sender<Value>>>>,
}
async fn callback(
    State(callback): State<Callback>,
    RawQuery(raw): RawQuery,
) -> (StatusCode, [(String, String); 2], Html<&'static str>) {
    let headers = [
        ("cache-control".into(), "no-store".into()),
        ("referrer-policy".into(), "no-referrer".into()),
    ];
    let mut values = HashMap::new();
    let mut duplicate = false;
    for (key, value) in url::form_urlencoded::parse(raw.as_deref().unwrap_or("").as_bytes()) {
        duplicate |= values
            .insert(key.into_owned(), value.into_owned())
            .is_some();
    }
    if duplicate
        || values.get("state") != Some(&callback.state)
        || values.contains_key("code") == values.contains_key("error")
    {
        return (
            StatusCode::BAD_REQUEST,
            headers,
            Html("Invalid authorization callback."),
        );
    }
    let value = json!({"state":values.get("state"),"code":values.get("code"),"client_id":values.get("client_id"),"error":values.get("error")});
    let sender = callback
        .sender
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .take();
    if let Some(sender) = sender {
        let _ = sender.send(value);
    }
    (
        StatusCode::OK,
        headers,
        Html("Authorization received. Return to the Astra terminal."),
    )
}

pub fn validate_authorization_url(value: &str, redirect: &str, state: &str) -> Result<(), String> {
    let url = url::Url::parse(value).map_err(|_| "Invalid ChatGPT authorization URL")?;
    if url.scheme() != "https"
        || url.host_str() != Some("auth.openai.com")
        || url.port_or_known_default() != Some(443)
        || url.path() != "/api/accounts/authorize"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err("Server returned an untrusted ChatGPT authorization origin".into());
    }
    let pairs: Vec<_> = url.query_pairs().collect();
    for (key, expected) in [
        ("redirect_uri", redirect),
        ("state", state),
        ("code_challenge_method", "S256"),
    ] {
        let found: Vec<_> = pairs.iter().filter(|(name, _)| name == key).collect();
        if found.len() != 1 || found[0].1 != expected {
            return Err("Server returned an invalid ChatGPT authorization binding".into());
        }
    }
    Ok(())
}

#[derive(Debug)]
pub(crate) enum ConnectProgress {
    Waiting(String),
    BrowserLaunchFailed,
    Completing,
}

pub async fn connect(
    api: &ThinClient,
    token: &str,
    args: ModelConnectArgs,
    profile: Option<&str>,
) -> Result<Value, String> {
    connect_with_progress(api, token, args, profile, CancellationToken::new(), |progress| {
        match progress {
            ConnectProgress::Waiting(url) => eprintln!("Authorize ChatGPT in your browser: {url}\nCredentials are stored encrypted on the selected Astra Server."),
            ConnectProgress::BrowserLaunchFailed => eprintln!("Browser did not open; use the authorization link above."),
            ConnectProgress::Completing => {},
        }
        Ok(())
    }).await
}

pub(crate) async fn connect_with_progress(
    api: &ThinClient,
    token: &str,
    args: ModelConnectArgs,
    profile: Option<&str>,
    cancel: CancellationToken,
    mut progress: impl FnMut(ConnectProgress) -> Result<(), String>,
) -> Result<Value, String> {
    if args.provider != "chatgpt" {
        return Err("Unsupported subscription provider".into());
    }
    let base = api.base_url();
    if base.scheme() != "https"
        && !(base.scheme() == "http"
            && matches!(
                base.host_str(),
                Some("127.0.0.1" | "localhost" | "[::1]" | "::1")
            ))
    {
        return Err("Remote model credential linking requires HTTPS".into());
    }
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .map_err(|_| "Cannot listen for the ChatGPT callback")?;
    let redirect = format!(
        "http://127.0.0.1:{}/auth/callback",
        listener
            .local_addr()
            .map_err(|_| "Cannot read callback port")?
            .port()
    );
    use crate::cli::session::session_runtime::{AdmittedAuth, capture_admitted_auth_owner};
    let auth = AdmittedAuth::new(
        token,
        capture_admitted_auth_owner(api, profile, token).await,
    );
    let body = api
        .post_bearer_path_json_text(
            token,
            AUTHORIZATIONS,
            &json!({"redirect_uri":redirect,"label":args.label,"connection_id":args.connection,"retry_authorization_id":args.retry_authorization_id}),
        )
        .await
        .map_err(map_thin_err)?;
    let started: Value =
        serde_json::from_str(&body).map_err(|_| "Invalid authorization response")?;
    let id = started["authorization_id"]
        .as_str()
        .ok_or("Authorization ID missing")?;
    uuid::Uuid::parse_str(id).map_err(|_| "Invalid authorization ID")?;
    let callback = async {
        let state = started["state"]
            .as_str()
            .ok_or("Authorization state missing")?
            .to_owned();
        let url = started["authorization_url"]
            .as_str()
            .ok_or("Authorization URL missing")?;
        validate_authorization_url(url, &redirect, &state)?;
        progress(ConnectProgress::Waiting(url.to_owned()))?;
        let value = wait_for_browser_callback(listener, state, url, cancel, &mut progress).await?;
        progress(ConnectProgress::Completing)?;
        Ok::<_, String>(value)
    }
    .await;
    let complete = match callback {
        Ok(value) => value,
        Err(error) => {
            if let Some(token) = auth.access_token(api, None).await
                && api
                    .delete_bearer_path_text(&token, &format!("{AUTHORIZATIONS}/{id}"))
                    .await
                    .is_ok()
            {
                return Err(error);
            }
            return Err(format!(
                "{error}. Remote authorization cancellation could not be confirmed."
            ));
        }
    };
    let token = auth
        .access_token(api, None)
        .await
        .ok_or("Astra session changed or expired during authorization; log in and reconnect")?;
    let body = api
        .post_bearer_path_json_text(&token, &format!("{AUTHORIZATIONS}/{id}/complete"), &complete)
        .await
        .map_err(|failure| format!("{}; inspect `astra model connections`. For a failed code exchange retry with `astra model connect chatgpt --retry {id}`",map_thin_err(failure)))?;
    serde_json::from_str(&body).map_err(|_| "Invalid model connection response".into())
}

pub(crate) async fn wait_for_browser_callback(
    listener: tokio::net::TcpListener,
    state: String,
    url: &str,
    cancel: CancellationToken,
    progress: &mut impl FnMut(ConnectProgress) -> Result<(), String>,
) -> Result<Value, String> {
    let (sender, receiver) = oneshot::channel();
    let router = Router::new()
        .route("/auth/callback", get(callback))
        .with_state(Callback {
            state,
            sender: Arc::new(Mutex::new(Some(sender))),
        });
    let stop = CancellationToken::new();
    let stop_server = stop.clone();
    let mut server = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(stop_server.cancelled_owned())
            .await
    }));
    if crate::cli::auth_flow::browser_launcher::launch_login_url(url.to_owned())
        .await
        .is_err()
    {
        let _ = progress(ConnectProgress::BrowserLaunchFailed);
    }
    let result = tokio::select! {
        result=receiver=>result.map_err(|_| "Authorization callback closed".to_owned()),
        _=tokio::time::sleep(Duration::from_secs(900))=>Err("ChatGPT authorization timed out".into()),
        _=tokio::signal::ctrl_c()=>Err("ChatGPT authorization cancelled".into()),
        _=cancel.cancelled()=>Err("ChatGPT authorization cancelled".into()),
    };
    stop.cancel();
    if tokio::time::timeout(Duration::from_secs(2), &mut server)
        .await
        .is_err()
    {
        server.abort();
        let _ = server.await;
    }
    result
}

pub async fn select_connection(
    api: &ThinClient,
    token: &str,
    provided: Option<String>,
    interactive: bool,
    profile: Option<&str>,
) -> Result<String, String> {
    if let Some(id) = provided {
        uuid::Uuid::parse_str(&id).map_err(|_| "Use the exact connection UUID")?;
        return Ok(id);
    }
    if !interactive {
        return Err(
            "--connection is required for subscription models in non-interactive mode".into(),
        );
    }
    let body = api
        .get_bearer_path_query_text(token, CONNECTIONS, &[])
        .await
        .map_err(map_thin_err)?;
    let value: Value = serde_json::from_str(&body).map_err(|_| "Invalid connection list")?;
    let items = value["items"].as_array().ok_or("Invalid connection list")?;
    let mut labels: Vec<String> = items
        .iter()
        .filter(|item| item["status"] == "connected")
        .map(|item| {
            format!(
                "{} · {}",
                item["label"].as_str().unwrap_or("ChatGPT"),
                item["connection_id"].as_str().unwrap_or("")
            )
        })
        .collect();
    labels.push("Link another ChatGPT account".into());
    let choice = inquire::Select::new("ChatGPT connection:", labels)
        .prompt()
        .map_err(|e| e.to_string())?;
    if choice == "Link another ChatGPT account" {
        let value = connect(
            api,
            token,
            ModelConnectArgs {
                provider: "chatgpt".into(),
                label: None,
                connection: None,
                retry_authorization_id: None,
            },
            profile,
        )
        .await?;
        return value["connection"]["connection_id"]
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| "Connection ID missing".into());
    }
    choice
        .rsplit_once(" · ")
        .map(|(_, id)| id.to_owned())
        .ok_or_else(|| "Invalid connection selection".into())
}

pub async fn select_model(
    api: &ThinClient,
    token: &str,
    connection: &str,
) -> Result<String, String> {
    let body = api
        .get_bearer_path_query_text(token, &connection_path(connection, "models")?, &[])
        .await
        .map_err(map_thin_err)?;
    let catalog: Value =
        serde_json::from_str(&body).map_err(|_| "Invalid subscription model catalog")?;
    let choices = catalog["items"]
        .as_array()
        .ok_or("Invalid subscription catalog")?
        .iter()
        .filter_map(|item| item["slug"].as_str().map(str::to_owned))
        .collect::<Vec<_>>();
    if choices.is_empty() {
        return Err("This ChatGPT account exposes no selectable models".into());
    }
    inquire::Select::new("Subscription model:", choices)
        .prompt()
        .map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn browser_link_must_match_origin_state_and_exact_callback() {
        let mut url = url::Url::parse("https://auth.openai.com/api/accounts/authorize").unwrap();
        let redirect = "http://127.0.0.1:12345/auth/callback";
        url.query_pairs_mut()
            .append_pair("state", "secret-state")
            .append_pair("redirect_uri", redirect)
            .append_pair("code_challenge_method", "S256");
        assert!(validate_authorization_url(url.as_str(), redirect, "secret-state").is_ok());
        assert!(validate_authorization_url(url.as_str(), redirect, "different-state").is_err());
        let mut other = url.clone();
        other.set_host(Some("example.test")).unwrap();
        assert!(validate_authorization_url(other.as_str(), redirect, "secret-state").is_err());
        url.query_pairs_mut().append_pair("state", "secret-state");
        assert!(validate_authorization_url(url.as_str(), redirect, "secret-state").is_err());
    }
    #[tokio::test]
    async fn abandoned_authorization_reports_the_remote_cancellation_outcome() {
        use wiremock::{
            Mock, MockServer, ResponseTemplate,
            matchers::{header, method, path},
        };
        for (status, confirmed) in [(204, true), (503, false)] {
            let server = MockServer::start().await;
            let id = uuid::Uuid::new_v4().to_string();
            Mock::given(method("POST"))
                .and(path(AUTHORIZATIONS))
                .respond_with(
                    ResponseTemplate::new(200).set_body_json(json!({"authorization_id":id})),
                )
                .mount(&server)
                .await;
            Mock::given(method("DELETE"))
                .and(path(format!("{AUTHORIZATIONS}/{id}")))
                .and(header("authorization", "Bearer synthetic-original"))
                .respond_with(ResponseTemplate::new(status))
                .expect(1)
                .mount(&server)
                .await;
            let api = ThinClient::new(&server.uri(), None).unwrap();
            let error = connect_with_progress(
                &api,
                "synthetic-original",
                ModelConnectArgs {
                    provider: "chatgpt".into(),
                    label: None,
                    connection: None,
                    retry_authorization_id: None,
                },
                None,
                CancellationToken::new(),
                |_| Ok(()),
            )
            .await
            .unwrap_err();
            assert!(error.contains("Authorization state missing"));
            assert_eq!(
                error.contains("cancellation could not be confirmed"),
                !confirmed
            );
        }
    }

    #[tokio::test]
    async fn invalid_callback_does_not_consume_the_pending_attempt() {
        let (sender, receiver) = oneshot::channel();
        let state = Callback {
            state: "expected".into(),
            sender: Arc::new(Mutex::new(Some(sender))),
        };
        let bad = RawQuery(Some("state=wrong&code=code".into()));
        assert_eq!(
            callback(State(state.clone()), bad).await.0,
            StatusCode::BAD_REQUEST
        );
        assert!(state.sender.lock().unwrap().is_some());
        assert_eq!(
            callback(
                State(state.clone()),
                RawQuery(Some("state=expected&state=expected&code=code".into()))
            )
            .await
            .0,
            StatusCode::BAD_REQUEST
        );
        let good = RawQuery(Some("state=expected&code=code".into()));
        assert_eq!(callback(State(state), good).await.0, StatusCode::OK);
        assert_eq!(receiver.await.unwrap()["code"], "code");
    }
}
