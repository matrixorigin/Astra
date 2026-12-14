//! Delivery of durable Run admission hints. The Run tree remains authoritative.
use std::{
    collections::HashMap,
    convert::Infallible,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use astra_services::runs::RunTreeNotice;
use axum::response::sse::{Event, Sse};
use tokio::sync::{broadcast, watch};
use tokio_util::sync::CancellationToken;

use super::*;

type Scope = (String, String, bool);
type Sender = broadcast::Sender<RunTreeNotice>;

#[derive(Default)]
pub(crate) struct RunObservation {
    sessions: Mutex<HashMap<Scope, Weak<Sender>>>,
    gap: watch::Sender<()>,
    live_peers: AtomicUsize,
    delivery_active: AtomicBool,
    pub(crate) shutdown: CancellationToken,
}

impl RunObservation {
    fn has_coverage(&self, peers: &Peers) -> bool {
        self.delivery_active.load(Ordering::Acquire)
            && self.live_peers.load(Ordering::Acquire) == peers.origins.len()
    }

    fn subscribe(
        self: &Arc<Self>,
        scope: (String, String),
        include_capacity: bool,
    ) -> Subscription {
        let scope = (scope.0, scope.1, include_capacity);
        let mut sessions = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        let sender = sessions
            .get(&scope)
            .and_then(Weak::upgrade)
            .unwrap_or_else(|| {
                let sender = Arc::new(broadcast::channel(16).0);
                sessions.insert(scope.clone(), Arc::downgrade(&sender));
                sender
            });
        let receiver = sender.subscribe();
        Subscription {
            observation: Arc::clone(self),
            scope,
            sender,
            receiver,
            gap: self.gap.subscribe(),
        }
    }

    pub(crate) fn publish(&self, notice: RunTreeNotice) {
        let sessions = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        let mut scope = (notice.user_id.clone(), notice.session_id.clone(), false);
        let normal = if notice.capacity_changed {
            None
        } else {
            sessions.get(&scope).and_then(Weak::upgrade)
        };
        scope.2 = true;
        let with_capacity = sessions.get(&scope).and_then(Weak::upgrade);
        match (normal, with_capacity) {
            (Some(normal), Some(with_capacity)) => {
                let _ = normal.send(notice.clone());
                let _ = with_capacity.send(notice);
            }
            (Some(sender), None) | (None, Some(sender)) => {
                let _ = sender.send(notice);
            }
            (None, None) => {}
        }
    }
}

struct Subscription {
    observation: Arc<RunObservation>,
    scope: Scope,
    sender: Arc<Sender>,
    receiver: broadcast::Receiver<RunTreeNotice>,
    gap: watch::Receiver<()>,
}

impl Drop for Subscription {
    fn drop(&mut self) {
        let mut sessions = self
            .observation
            .sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        // Publish and subscribe hold the same lock when upgrading the weak ref.
        if Arc::strong_count(&self.sender) == 1 {
            sessions.remove(&self.scope);
        }
    }
}

pub(crate) async fn session_run_admissions(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    Query(options): Query<RunObservationOptions>,
    headers: HeaderMap,
) -> Result<
    Sse<impl futures_util::Stream<Item = Result<Event, Infallible>>>,
    (StatusCode, Json<ErrorResponse>),
> {
    let observation = &state.run_observation;
    let Some(peers) = state.run_observation_peers.as_ref() else {
        return Err(error_response(
            StatusCode::NOT_IMPLEMENTED,
            "Run observation peers are not configured",
        ));
    };
    if !observation.has_coverage(peers) {
        return Err(error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "Run observation peers unavailable",
        ));
    }
    let user = state.auth_service.current_user(&headers).await?;
    let session_id = state
        .session_service
        .resolve_owned_session_id(session_id, user.user_id.clone())
        .await?;
    let mut subscription = state
        .run_observation
        .subscribe((user.user_id.clone(), session_id), options.include_capacity);
    if !observation.has_coverage(peers) {
        return Err(error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "Run observation peers unavailable",
        ));
    }
    let events = async_stream::stream! {
        // A client reads its baseline after receiving this acknowledgment.
        yield Ok(Event::default().data(r#"{"type":"run_observation_ready"}"#));
        let interval = Duration::from_secs(15);
        let mut heartbeat = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            let received = tokio::select! {
                biased;
                _ = subscription.observation.shutdown.cancelled() => break,
                _ = subscription.gap.changed() => {
                    yield Ok(Event::default().data(r#"{"type":"run_observation_gap"}"#));
                    break;
                }
                _ = heartbeat.tick() => {
                    yield Ok(Event::default().data(r#"{"type":"run_observation_heartbeat"}"#));
                    continue;
                }
                notice = subscription.receiver.recv() => notice,
            };
            match received {
                Ok(notice) => {
                    // A keepalive conveys no Session fact. Reauthorize before
                    // delivering each fact, including on long-lived connections.
                    if !tokio::time::timeout(Duration::from_secs(5), state.auth_service.current_user(&headers))
                        .await.is_ok_and(|result| result.is_ok_and(|current| current.user_id == user.user_id)) {
                        break;
                    }
                    let event = if notice.capacity_changed {
                        "capacity_changed"
                    } else { match (notice.confirmed, &notice.run_id) {
                        (true, Some(_)) => "admitted",
                        (true, None) => "deleted",
                        (false, _) => "uncertain",
                    }};
                    let data = serde_json::json!({
                        "type": "run_observation_notice",
                        "event": event,
                        "run_id": notice.run_id,
                    });
                    yield Ok(Event::default().data(data.to_string()));
                }
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    yield Ok(Event::default().data(r#"{"type":"run_observation_gap"}"#));
                    break;
                }
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
    };
    Ok(Sse::new(events))
}

#[derive(Default, serde::Deserialize)]
pub(crate) struct RunObservationOptions {
    #[serde(default)]
    include_capacity: bool,
}

pub(crate) fn spawn_local_delivery(
    state: &AppState,
    cancel: tokio_util::sync::CancellationToken,
) -> tokio::task::JoinHandle<()> {
    let observation = Arc::clone(&state.run_observation);
    let mut admissions = state.run_admissions.subscribe();
    let mut capacities = state.run_capacity.subscribe();
    observation.delivery_active.store(true, Ordering::Release);
    tokio::spawn(async move {
        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => break,
                notice = admissions.recv() => match notice {
                    Ok(notice) => observation.publish(notice),
                    Err(broadcast::error::RecvError::Lagged(_)) => { observation.gap.send_replace(()); },
                    Err(broadcast::error::RecvError::Closed) => break,
                },
                notice = capacities.recv() => match notice {
                    Ok(notice) => observation.publish(notice),
                    // Capacity changes are hints; the existing safety read
                    // recovers a lost hint without invalidating other sessions.
                    Err(broadcast::error::RecvError::Lagged(_)) => {},
                    Err(broadcast::error::RecvError::Closed) => break,
                },
            }
        }
        observation.delivery_active.store(false, Ordering::Release);
        observation.gap.send_replace(());
    })
}

const PEER_ADMISSIONS_PATH: &str = "/service/run-admissions";
const PEER_HEARTBEAT: Duration = Duration::from_secs(10);
const MAX_PEER_NOTICE_BYTES: usize = 2048;

#[derive(Clone)]
pub(crate) struct Peers {
    origins: Vec<reqwest::Url>,
    credential: String,
    client: reqwest::Client,
}

impl Peers {
    pub(crate) fn configured(key: [u8; 32]) -> Result<Option<Self>, String> {
        use base64::Engine;

        let Some(origins) = std::env::var_os("ASTRA_RUN_OBSERVATION_PEERS") else {
            return Ok(None);
        };
        let origins = origins
            .into_string()
            .map_err(|_| "Run observation peer origins must be UTF-8")?;
        let origins = if origins.trim().is_empty() {
            Vec::new()
        } else {
            origins
                .split(',')
                .map(str::trim)
                .map(parse_peer_origin)
                .collect::<Result<Vec<_>, _>>()?
        };
        if origins.len() > 16
            || origins
                .iter()
                .enumerate()
                .any(|(i, origin)| origins[..i].contains(origin))
        {
            return Err("Run observation requires at most 16 distinct peer origins".into());
        }
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(5))
            .read_timeout(PEER_HEARTBEAT * 3)
            .build()
            .map_err(|e| e.to_string())?;
        Ok(Some(Self {
            origins,
            credential: base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(key),
            client,
        }))
    }

    fn authorized(&self, headers: &HeaderMap) -> bool {
        let Some(provided) = headers
            .get(axum::http::header::AUTHORIZATION)
            .and_then(|header| header.as_bytes().strip_prefix(b"Bearer "))
        else {
            return false;
        };
        let expected = self.credential.as_bytes();
        provided.len() == expected.len()
            && provided
                .iter()
                .zip(expected)
                .fold(0, |diff, (a, b)| diff | (a ^ b))
                == 0
    }
}

fn parse_peer_origin(origin: &str) -> Result<reqwest::Url, String> {
    let url = reqwest::Url::parse(origin).map_err(|_| "Invalid Run observation peer origin")?;
    if url.scheme() != "https"
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || url.path() != "/"
    {
        return Err(
            "Run observation peers require HTTPS origins without credentials or paths".into(),
        );
    }
    Ok(url)
}

pub(crate) async fn peer_run_admissions(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<axum::response::Response, StatusCode> {
    if !state
        .run_observation_peers
        .as_ref()
        .is_some_and(|peers| peers.authorized(&headers))
    {
        return Err(StatusCode::UNAUTHORIZED);
    }
    // Export only this Server's own commit notices. Received peer events are
    // delivered to local subscribers and never fed into this channel.
    let mut admissions = state.run_admissions.subscribe();
    let mut capacities = state.run_capacity.subscribe();
    let shutdown = state.run_observation.shutdown.clone();
    let events = async_stream::stream! {
        yield Ok::<_, Infallible>("null\n".to_owned());
        let mut heartbeat = tokio::time::interval_at(
            tokio::time::Instant::now() + PEER_HEARTBEAT, PEER_HEARTBEAT,
        );
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            let notice = tokio::select! {
                biased;
                _ = shutdown.cancelled() => break,
                notice = admissions.recv() => {
                    // Stream termination is the gap signal on overflow.
                    let Ok(notice) = notice else { break };
                    notice
                }
                notice = capacities.recv() => match notice {
                    Ok(notice) => notice,
                    // Missing a hint falls back to the normal safety read.
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => break,
                },
                _ = heartbeat.tick() => {
                    yield Ok("null\n".to_owned());
                    continue;
                }
            };
            let Ok(mut line) = serde_json::to_string(&notice) else { break };
            if line.len() >= MAX_PEER_NOTICE_BYTES { break }
            line.push('\n');
            yield Ok(line);
        }
    };
    Ok(axum::response::Response::builder()
        .header(axum::http::header::CONTENT_TYPE, "application/x-ndjson")
        .header(axum::http::header::CACHE_CONTROL, "no-store")
        .body(axum::body::Body::from_stream(events))
        .expect("static Run observation response headers"))
}

pub(crate) fn spawn_peer_delivery(
    state: &AppState,
    cancel: CancellationToken,
) -> Vec<tokio::task::JoinHandle<()>> {
    let Some(peers) = state.run_observation_peers.as_ref() else {
        return Vec::new();
    };
    peers.origins.iter().map(|origin| {
        let client = peers.client.clone();
        let credential = peers.credential.clone();
        let endpoint = origin.join(PEER_ADMISSIONS_PATH).expect("validated peer URL");
        let observation = Arc::clone(&state.run_observation);
        let cancel = cancel.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return,
                    () = receive_peer_notices(&client, &endpoint, &credential, &observation) => {}
                }
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return,
                    _ = tokio::time::sleep(Duration::from_secs(5)) => {}
                }
            }
        })
    }).collect()
}

async fn receive_peer_notices(
    client: &reqwest::Client,
    endpoint: &reqwest::Url,
    credential: &str,
    observation: &RunObservation,
) {
    let Ok(response) = client
        .get(endpoint.clone())
        .bearer_auth(credential)
        .send()
        .await
    else {
        return;
    };
    if response.status() != reqwest::StatusCode::OK
        || !response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .is_some_and(|value| value == "application/x-ndjson")
    {
        return;
    }
    let mut response = response;
    let mut line = Vec::new();
    let mut connected = None;
    while let Ok(Some(chunk)) = response.chunk().await {
        for fragment in chunk.split_inclusive(|byte| *byte == b'\n') {
            if line.len() + fragment.len() > MAX_PEER_NOTICE_BYTES {
                return;
            }
            line.extend_from_slice(fragment);
            if fragment.last() == Some(&b'\n') {
                match serde_json::from_slice::<Option<RunTreeNotice>>(&line) {
                    Ok(Some(notice)) if connected.is_some() => observation.publish(notice),
                    Ok(Some(_)) => return,
                    Ok(None) if connected.is_none() => {
                        observation.live_peers.fetch_add(1, Ordering::AcqRel);
                        connected = Some(LivePeer(observation));
                    }
                    Ok(None) => {}
                    Err(_) => return,
                }
                line.clear();
            }
        }
    }
}

struct LivePeer<'a>(&'a RunObservation);

impl Drop for LivePeer<'_> {
    fn drop(&mut self) {
        self.0.live_peers.fetch_sub(1, Ordering::AcqRel);
        self.0.gap.send_replace(());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Healthy;
    #[async_trait::async_trait]
    impl crate::HealthChecker for Healthy {
        async fn database_healthy(&self) -> bool {
            true
        }
    }

    fn covered_state(auth: Arc<dyn astra_services::auth::AuthService>) -> AppState {
        let mut state = AppState::new(crate::ServiceInfo::default(), Arc::new(Healthy))
            .with_auth_service(auth)
            .with_session_service(Arc::new(
                super::super::session_run_tree::tests::OwnedSessionService { allow: true },
            ));
        state.run_observation_peers = Some(Peers {
            origins: vec![],
            credential: "test-peer".into(),
            client: reqwest::Client::new(),
        });
        state
            .run_observation
            .delivery_active
            .store(true, Ordering::Release);
        state
    }

    #[tokio::test]
    async fn capacity_burst_does_not_invalidate_uninterested_sessions_at_source() {
        let state = AppState::new(crate::ServiceInfo::default(), Arc::new(Healthy));
        let mut observer = state
            .run_observation
            .subscribe(("owner".into(), "session".into()), false);
        let mut waiting = state
            .run_observation
            .subscribe(("waiting".into(), "session".into()), true);
        let cancel = CancellationToken::new();
        let delivery = spawn_local_delivery(&state, cancel.clone());
        let unrelated = RunTreeNotice {
            user_id: "other".into(),
            session_id: "unrelated".into(),
            run_id: None,
            confirmed: false,
            capacity_changed: true,
        };
        for _ in 0..257 {
            state.run_capacity.send(unrelated.clone()).unwrap();
        }
        let hint = RunTreeNotice {
            user_id: "waiting".into(),
            session_id: "session".into(),
            ..unrelated
        };
        state.run_capacity.send(hint.clone()).unwrap();
        let admission = RunTreeNotice {
            user_id: "owner".into(),
            session_id: "session".into(),
            run_id: Some("run".into()),
            confirmed: true,
            capacity_changed: false,
        };
        state.run_admissions.send(admission.clone()).unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(3), observer.receiver.recv())
                .await
                .unwrap()
                .unwrap(),
            admission
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(3), waiting.receiver.recv())
                .await
                .unwrap()
                .unwrap(),
            hint
        );
        assert!(!observer.gap.has_changed().unwrap());
        for _ in 0..257 {
            state.run_admissions.send(admission.clone()).unwrap();
        }
        tokio::time::timeout(Duration::from_secs(3), observer.gap.changed())
            .await
            .unwrap()
            .unwrap();
        cancel.cancel();
        delivery.await.unwrap();
    }

    #[tokio::test]
    async fn capacity_burst_does_not_disconnect_peer_admission_delivery() {
        use astra_services::auth::StubAuthService;
        use futures_util::StreamExt;

        let state = covered_state(Arc::new(StubAuthService));
        let mut headers = HeaderMap::new();
        headers.insert("authorization", "Bearer test-peer".parse().unwrap());
        let response = peer_run_admissions(State(state.clone()), headers)
            .await
            .unwrap();
        let mut body = response.into_body().into_data_stream();
        assert_eq!(&body.next().await.unwrap().unwrap()[..], b"null\n");

        let unrelated = RunTreeNotice {
            user_id: "other".into(),
            session_id: "unrelated".into(),
            run_id: None,
            confirmed: false,
            capacity_changed: true,
        };
        for _ in 0..257 {
            state.run_capacity.send(unrelated.clone()).unwrap();
        }
        let hint = RunTreeNotice {
            user_id: "waiting".into(),
            session_id: "session".into(),
            ..unrelated
        };
        state.run_capacity.send(hint.clone()).unwrap();
        let admission = RunTreeNotice {
            user_id: "owner".into(),
            session_id: "session".into(),
            run_id: Some("run".into()),
            confirmed: true,
            capacity_changed: false,
        };
        state.run_admissions.send(admission.clone()).unwrap();
        let first = tokio::time::timeout(Duration::from_secs(3), body.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<RunTreeNotice>(&first).unwrap(),
            admission
        );
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let next = body.next().await.unwrap().unwrap();
                if serde_json::from_slice::<RunTreeNotice>(&next).unwrap() == hint {
                    break;
                }
            }
        })
        .await
        .unwrap();
        for _ in 0..257 {
            state.run_admissions.send(admission.clone()).unwrap();
        }
        assert!(
            tokio::time::timeout(Duration::from_secs(3), body.next())
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn capacity_burst_does_not_gap_observers_without_capacity_interest() {
        use astra_services::auth::StubAuthService;
        use axum::response::IntoResponse;
        use futures_util::StreamExt;

        let state = covered_state(Arc::new(StubAuthService));
        let observation = state.run_observation.clone();
        let mut headers = HeaderMap::new();
        headers.insert("authorization", "Bearer test".parse().unwrap());
        let response = session_run_admissions(
            State(state),
            Path("session-1".into()),
            Query(RunObservationOptions::default()),
            headers,
        )
        .await
        .unwrap()
        .into_response();
        let mut body = response.into_body().into_data_stream();
        let ready = body.next().await.unwrap().unwrap();
        assert!(String::from_utf8_lossy(&ready).contains("run_observation_ready"));

        let mut notice = RunTreeNotice {
            user_id: "test-user".into(),
            session_id: "session-1".into(),
            run_id: None,
            confirmed: false,
            capacity_changed: true,
        };
        for _ in 0..32 {
            observation.publish(notice.clone());
        }
        notice.run_id = Some("run-1".into());
        notice.confirmed = true;
        notice.capacity_changed = false;
        observation.publish(notice);
        let event = tokio::time::timeout(Duration::from_secs(1), body.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(String::from_utf8_lossy(&event).contains("admitted"));
    }

    #[tokio::test]
    async fn capacity_notices_reauthorize_only_observers_that_requested_them() {
        use astra_services::auth::{
            AuthLoginRequestData, AuthRefreshRequestData, AuthRegisterRequestData, AuthService,
            AuthTokenRecord, AuthUserRecord, StubAuthService,
        };
        use futures_util::StreamExt;
        use std::sync::atomic::AtomicUsize;

        struct CountingAuth(AtomicUsize);
        #[async_trait::async_trait]
        impl AuthService for CountingAuth {
            async fn register(
                &self,
                _: AuthRegisterRequestData,
            ) -> Result<AuthUserRecord, (StatusCode, Json<ErrorResponse>)> {
                unreachable!()
            }
            async fn login(
                &self,
                _: AuthLoginRequestData,
            ) -> Result<AuthTokenRecord, (StatusCode, Json<ErrorResponse>)> {
                unreachable!()
            }
            async fn refresh(
                &self,
                _: AuthRefreshRequestData,
            ) -> Result<AuthTokenRecord, (StatusCode, Json<ErrorResponse>)> {
                unreachable!()
            }
            async fn logout(
                &self,
                _: AuthRefreshRequestData,
            ) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
                unreachable!()
            }
            async fn current_user(
                &self,
                headers: &HeaderMap,
            ) -> Result<AuthUserRecord, (StatusCode, Json<ErrorResponse>)> {
                self.0.fetch_add(1, Ordering::SeqCst);
                StubAuthService.current_user(headers).await
            }
        }

        let auth = Arc::new(CountingAuth(AtomicUsize::new(0)));
        let state = covered_state(auth.clone());
        let observation = state.run_observation.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let app = axum::Router::new()
            .route(
                "/sessions/{session_id}/runs/admissions",
                axum::routing::get(session_run_admissions),
            )
            .with_state(state);
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let url = format!("{base}/sessions/session-1/runs/admissions");
        let mut normal = client
            .get(&url)
            .bearer_auth("test")
            .send()
            .await
            .unwrap()
            .bytes_stream();
        let mut waiting = client
            .get(&url)
            .bearer_auth("test")
            .query(&[("include_capacity", true)])
            .send()
            .await
            .unwrap()
            .bytes_stream();
        assert!(
            String::from_utf8_lossy(&normal.next().await.unwrap().unwrap())
                .contains("run_observation_ready")
        );
        assert!(
            String::from_utf8_lossy(&waiting.next().await.unwrap().unwrap())
                .contains("run_observation_ready")
        );
        assert_eq!(auth.0.load(Ordering::SeqCst), 2);
        observation.publish(RunTreeNotice {
            user_id: "test-user".into(),
            session_id: "session-1".into(),
            run_id: None,
            confirmed: false,
            capacity_changed: true,
        });
        let event = tokio::time::timeout(Duration::from_secs(2), waiting.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(String::from_utf8_lossy(&event).contains("capacity_changed"));
        observation.publish(RunTreeNotice {
            user_id: "test-user".into(),
            session_id: "session-1".into(),
            run_id: Some("run".into()),
            confirmed: true,
            capacity_changed: false,
        });
        let event = tokio::time::timeout(Duration::from_secs(2), normal.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(String::from_utf8_lossy(&event).contains("admitted"));
        let event = tokio::time::timeout(Duration::from_secs(2), waiting.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(String::from_utf8_lossy(&event).contains("admitted"));
        // Two initial authentications, the requested capacity event, and
        // one admission for each observer. The normal stream did not
        // reauthorize for an event it did not request.
        assert_eq!(auth.0.load(Ordering::SeqCst), 5);
        server.abort();
    }

    #[tokio::test]
    async fn admission_notices_only_wake_subscribers_of_the_same_owner_and_session() {
        let observation = Arc::new(RunObservation::default());
        let mut own = observation.subscribe(("owner".into(), "session".into()), true);
        let mut normal = observation.subscribe(("owner".into(), "session".into()), false);
        let mut foreign = observation.subscribe(("other".into(), "session".into()), true);
        let mut unrelated = observation.subscribe(("owner".into(), "second".into()), true);
        let notice = RunTreeNotice {
            user_id: "owner".into(),
            session_id: "session".into(),
            run_id: Some("run".into()),
            confirmed: false,
            capacity_changed: false,
        };
        observation.publish(notice.clone());
        assert_eq!(own.receiver.try_recv().unwrap(), notice);
        assert_eq!(normal.receiver.try_recv().unwrap(), notice);
        let capacity = RunTreeNotice {
            run_id: None,
            confirmed: false,
            capacity_changed: true,
            ..notice
        };
        observation.publish(capacity.clone());
        assert_eq!(own.receiver.try_recv().unwrap(), capacity);
        assert!(matches!(
            normal.receiver.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));
        assert!(matches!(
            foreign.receiver.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));
        assert!(matches!(
            unrelated.receiver.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));
        drop((own, normal, foreign, unrelated));
        assert!(observation.sessions.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn peer_stream_delivers_scoped_notice_and_reports_disconnect() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url =
            reqwest::Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let credential = "test-peer-credential".to_owned();
        let mut source = AppState::new(crate::ServiceInfo::default(), Arc::new(Healthy));
        source.run_observation_peers = Some(Peers {
            origins: vec![],
            credential: credential.clone(),
            client: client.clone(),
        });
        let source_shutdown = source.run_observation.shutdown.clone();
        let admissions = source.run_admissions.clone();
        let capacities = source.run_capacity.clone();
        let app = axum::Router::new()
            .route(
                PEER_ADMISSIONS_PATH,
                axum::routing::get(peer_run_admissions),
            )
            .with_state(source);
        let serve = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let mut target = AppState::new(crate::ServiceInfo::default(), Arc::new(Healthy));
        target.run_observation_peers = Some(Peers {
            origins: vec![url.clone()],
            credential,
            client: client.clone(),
        });
        let reject = client
            .get(url.join(PEER_ADMISSIONS_PATH).unwrap())
            .send()
            .await
            .unwrap();
        assert_eq!(reject.status(), StatusCode::UNAUTHORIZED);

        let mut subscription = target
            .run_observation
            .subscribe(("owner".into(), "session".into()), true);
        let cancel = CancellationToken::new();
        let peers = spawn_peer_delivery(&target, cancel.clone());
        tokio::time::timeout(Duration::from_secs(3), async {
            while target.run_observation.live_peers.load(Ordering::Acquire) != 1 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("authenticated peer became available");
        let notice = RunTreeNotice {
            user_id: "owner".into(),
            session_id: "session".into(),
            run_id: Some("run".into()),
            confirmed: true,
            capacity_changed: false,
        };
        admissions.send(notice.clone()).unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(3), subscription.receiver.recv())
                .await
                .unwrap()
                .unwrap(),
            notice
        );
        let capacity = RunTreeNotice {
            run_id: None,
            confirmed: false,
            capacity_changed: true,
            ..notice
        };
        capacities.send(capacity.clone()).unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(3), subscription.receiver.recv())
                .await
                .unwrap()
                .unwrap(),
            capacity
        );

        source_shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(3), subscription.gap.changed())
            .await
            .expect("closed peer is visible")
            .unwrap();
        assert_eq!(target.run_observation.live_peers.load(Ordering::Acquire), 0);
        cancel.cancel();
        for peer in peers {
            peer.await.unwrap();
        }
        serve.abort();
    }

    #[test]
    fn peer_origin_requires_a_direct_https_endpoint() {
        assert!(parse_peer_origin("https://peer.example").is_ok());
        for invalid in [
            "http://peer.example",
            "https://user:password@peer.example",
            "https://peer.example/path",
            "https://peer.example/?foo=bar",
        ] {
            assert!(parse_peer_origin(invalid).is_err(), "{invalid}");
        }
    }
}
