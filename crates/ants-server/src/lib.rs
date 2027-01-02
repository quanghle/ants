//! The authenticated listener, resumable events and revocation fences of ants-server.

#![cfg_attr(
    all(test, unix, feature = "host"),
    expect(clippy::disallowed_methods, reason = "host tests read and hear as they please")
)]

pub use ants_client::api::{Api, Events, HttpAnswer, HttpRequest};
pub use ants_daemon::tasks::keeper;

/// The command after the global bus options, and the arguments that belong to it.
pub fn leading(args: impl Iterator<Item = String>) -> (Option<String>, Vec<String>) {
    let args = args.collect::<Vec<_>>();
    let (command, rest) = ants_operator::leading(args.iter());
    (command.map(str::to_owned), rest.cloned().collect())
}

#[cfg(all(unix, feature = "host"))]
pub(crate) use ants_operator::{auth, credentials, people, signing, teams};
#[cfg(all(unix, feature = "host"))]
mod host;

/// Run the hosted signer or operator, which owns service SQL and never builds into a worker node.
#[cfg(all(unix, feature = "host"))]
pub fn host(args: Vec<String>) -> anyhow::Result<()> {
    host::command::run(args)
}

mod assistant;
mod config;
mod events;
mod listener_auth;
mod messaging;
mod registrations;
mod routes;
mod state;
mod tasks;
#[cfg(test)]
mod tests;
mod trails;

pub use config::Config;

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use ants_daemon::bus::relayed::GuardedKv as _;
use ants_proto::api::{self, Auth, ErrorCode, Problem, Route};
use ants_proto::{DeviceRevocation, verified_jwt};
use anyhow::{Context as _, Result};
use chrono::Utc;
use futures::StreamExt as _;
use http_body_util::{BodyExt as _, Full, StreamBody, combinators::BoxBody};
use hyper::body::{Bytes, Frame};
use hyper::header::{HeaderMap, HeaderValue};
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode, header};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder;
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::TlsAcceptor;
use uuid::Uuid;

use self::listener_auth::Principal;
use self::state::{Colony, State};

type Body = BoxBody<Bytes, Infallible>;
type ApiResult<T> = std::result::Result<T, Box<Problem>>;

struct ConnectionGuard(Arc<std::sync::atomic::AtomicUsize>, Arc<tokio::sync::Notify>);

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        if self.0.fetch_sub(1, std::sync::atomic::Ordering::SeqCst) == 1 {
            self.1.notify_one();
        }
    }
}

struct EventBody {
    input: tokio::sync::mpsc::UnboundedReceiver<String>,
    size: Arc<std::sync::atomic::AtomicUsize>,
    drain: Arc<tokio::sync::Notify>,
    stop: tokio::sync::watch::Receiver<bool>,
    colony: Arc<Colony>,
    principal: Principal,
    stream: Uuid,
    opened: std::time::Instant,
    receiver: state::Receiver,
}

impl Drop for EventBody {
    fn drop(&mut self) {
        self.colony.close_stream(&self.principal, self.stream, self.opened);
    }
}

impl EventBody {
    fn stream(self) -> impl futures::Stream<Item = Result<Frame<Bytes>, Infallible>> + Send {
        futures::stream::unfold(Some(self), |body| async move {
            let mut body = body?;
            let value = body.frame().await?;
            if value.starts_with("event: revoked\n") {
                return Some((Ok(Frame::data(Bytes::from(value))), None));
            }
            Some((Ok(Frame::data(Bytes::from(value))), Some(body)))
        })
    }

    fn terminal(&self) -> Option<String> {
        (self.receiver.terminal())().or_else(|| match self.colony.check(&self.principal) {
            Err(error) if error.code == ErrorCode::Revoked => Some(events::revoked("revoked")),
            Err(error) if error.code == ErrorCode::Fenced => Some(events::revoked("role_changed")),
            _ => None,
        })
    }

    async fn frame(&mut self) -> Option<String> {
        if let Some(frame) = self.terminal() {
            self.discard();
            return Some(frame);
        }
        if *self.stop.borrow_and_update() {
            self.discard();
            return None;
        }
        let frame = tokio::select! {
            biased;
            () = stop_set(&mut self.stop) => None,
            frame = self.input.recv() => frame,
        };
        let Some(frame) = frame else {
            self.discard();
            return self.terminal();
        };
        self.consumed(frame.len());
        if frame.starts_with("event: revoked\n") {
            return Some(frame);
        }
        if let Some(terminal) = self.terminal() {
            self.discard();
            return Some(terminal);
        }
        Some(frame)
    }

    fn consumed(&self, len: usize) {
        self.size
            .try_update(std::sync::atomic::Ordering::Relaxed, std::sync::atomic::Ordering::Relaxed, |size| {
                size.checked_sub(len)
            })
            .expect("queued SSE frame was counted");
        self.drain.notify_one();
    }

    fn discard(&mut self) {
        while let Ok(frame) = self.input.try_recv() {
            self.consumed(frame.len());
        }
    }
}

fn failure(code: ErrorCode) -> Box<Problem> {
    Box::new(Problem::new(code))
}

async fn stop_set(stop: &mut tokio::sync::watch::Receiver<bool>) {
    let _ = stop.wait_for(|stopped| *stopped).await;
}

/// The listener and all colonies served by it.
#[derive(Clone)]
pub struct Service {
    state: Arc<State>,
    tls: Option<TlsAcceptor>,
    progress: Arc<tokio::sync::OnceCell<tokio::task::JoinHandle<()>>>,
    stop: tokio::sync::watch::Sender<bool>,
    active: Arc<std::sync::atomic::AtomicUsize>,
    drained: Arc<tokio::sync::Notify>,
}

impl Service {
    pub fn new(config: Config) -> Result<Self> {
        let tls = config.tls()?;
        let state = State::new(config)?;
        Ok(Self {
            state: Arc::new(state),
            tls,
            progress: Arc::default(),
            stop: tokio::sync::watch::channel(false).0,
            active: Arc::default(),
            drained: Arc::default(),
        })
    }

    /// Stop accepting work and let in-flight HTTP requests and SSE connections close, bounded by the service manager.
    pub async fn drain(&self) {
        let _ = self.stop.send_replace(true);
        let bound = std::time::Duration::from_secs(30);
        let _ = tokio::time::timeout(bound, async {
            loop {
                let notified = self.drained.notified();
                if self.active.load(std::sync::atomic::Ordering::SeqCst) == 0 {
                    return;
                }
                notified.await;
            }
        })
        .await;
    }

    /// Bind the configured listener before accepting connections.
    pub async fn bind(&self) -> Result<TcpListener> {
        TcpListener::bind(self.state.listen).await.context("binding ants-server")
    }

    pub async fn run(self) -> Result<()> {
        let listener = self.bind().await?;
        tracing::info!(listen = %listener.local_addr()?, "ants-server listening");
        let _metrics = if let Some(address) = self.state.metrics_listen {
            Some(ants_daemon::monitoring::metrics::start(address, self.state.metrics.clone()).await?)
        } else {
            None
        };
        if let Some(watcher) = self.state.bus.as_ref() {
            let (client, js) = watcher.connection().await?;
            let (client, js) = (client.clone(), js.clone());
            let keeper = Arc::new(
                ants_daemon::tasks::keeper::Keeper::open(&js, watcher.js_domain.as_ref()).await?.with_admins(Some(
                    ants_daemon::tasks::keeper::AdminVerifier {
                        accounts: vec![watcher.colony.clone()],
                        devices: ants_daemon::records::direct_kv::DirectKv::new(
                            &js,
                            watcher.js_domain.as_ref(),
                            ants_proto::DEVICES_BUCKET,
                        )
                        .await?,
                    },
                )),
            );
            let _ = self.state.keeper.set(keeper.clone());
            let _ = self.state.js.set(js.clone());
            let kv = js
                .get_key_value(ants_proto::DEVICES_BUCKET)
                .await
                .context("opening the devices bucket for revocations")?;
            let mut entries = kv.guarded_watch("revoked.*").await.context("watching bus revocations")?;
            let mut keys = kv.keys().await.context("listing bus revocations")?;
            while let Some(key) = keys.next().await {
                let key = key.context("listing a bus revocation")?;
                if !key.starts_with("revoked.") {
                    continue;
                }
                let Some(entry) = kv.guarded_entry(&key).await.context("reading a bus revocation")? else {
                    continue;
                };
                if entry.operation != async_nats::jetstream::kv::Operation::Put {
                    continue;
                }
                let revocation: DeviceRevocation =
                    serde_json::from_slice(&entry.value).context("decoding a bus revocation")?;
                if ants_proto::revoked_device_key(&revocation.key) != entry.key {
                    anyhow::bail!("bus revocation key does not match its value");
                }
                self.observe(&watcher.colony, revocation)?;
            }
            let state = self.clone();
            let watch_colony = watcher.colony.clone();
            let watch = async move {
                while let Some(entry) = entries.next().await {
                    let entry = entry.context("reading a bus revocation")?;
                    if entry.operation != async_nats::jetstream::kv::Operation::Put {
                        continue;
                    }
                    let revocation: DeviceRevocation =
                        serde_json::from_slice(&entry.value).context("decoding a bus revocation")?;
                    if ants_proto::revoked_device_key(&revocation.key) != entry.key {
                        anyhow::bail!("bus revocation key does not match its value");
                    }
                    state.observe(&watch_colony, revocation)?;
                }
                anyhow::bail!("bus revocation watch ended");
            };
            let progress = async {
                loop {
                    match self.start_progress().await {
                        Ok(()) => return std::future::pending::<Result<()>>().await,
                        Err(error) => {
                            tracing::warn!(%error, "starting durable trail progress; retrying");
                            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                        }
                    }
                }
            };
            let accept = self.accept(listener);
            let tasks = ants_daemon::tasks::keeper::serve_keeper(
                client,
                &keeper,
                &js,
                watcher.js_domain.as_ref(),
                std::time::Duration::from_secs(120),
            );
            tokio::select! { result = accept => result, result = watch => result, result = progress => result, result = tasks => result }
        } else {
            self.accept(listener).await
        }
    }

    pub async fn accept(&self, listener: TcpListener) -> Result<()> {
        loop {
            let (tcp, peer) = listener.accept().await.context("accepting ants-server connection")?;
            let service = self.clone();
            service.active.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            tokio::spawn(async move {
                let _guard = ConnectionGuard(service.active.clone(), service.drained.clone());
                if let Err(error) = service.connection(tcp).await {
                    tracing::debug!(%peer, "ants-server connection: {error:#}");
                }
            });
        }
    }

    /// Fence durable SSE cursors after restoring the service's recovery store.
    pub fn restore(&self, colony: &str) -> Result<()> {
        self.colony(colony).context("unknown colony")?.restore()
    }

    async fn connection(&self, tcp: TcpStream) -> Result<()> {
        let service = self.clone();
        let mut stop = self.stop.subscribe();
        let stopped = async move {
            let _ = stop.wait_for(|stopped| *stopped).await;
        };
        tokio::pin!(stopped);
        let handler = service_fn(move |request| {
            let service = service.clone();
            async move { Ok::<_, Infallible>(Box::pin(service.request(request)).await) }
        });
        let mut builder = Builder::new(TokioExecutor::new());
        // Signed device JWTs can be large; leave room for the largest batched reaction URI as well.
        builder.http2().max_header_list_size(32 * 1024);
        if let Some(tls) = &self.tls {
            let stream = tokio::select! {
                biased;
                () = &mut stopped => return Ok(()),
                stream = tls.accept(tcp) => stream.context("TLS handshake")?,
            };
            let mut connection = std::pin::pin!(builder.serve_connection(TokioIo::new(stream), handler));
            tokio::select! {
                result = &mut connection => result.map_err(|e| anyhow::anyhow!("{e}"))?,
                () = &mut stopped => { connection.as_mut().graceful_shutdown(); connection.await.map_err(|e| anyhow::anyhow!("{e}"))?; }
            }
        } else {
            let mut connection = std::pin::pin!(builder.serve_connection(TokioIo::new(tcp), handler));
            tokio::select! {
                result = &mut connection => result.map_err(|e| anyhow::anyhow!("{e}"))?,
                () = &mut stopped => { connection.as_mut().graceful_shutdown(); connection.await.map_err(|e| anyhow::anyhow!("{e}"))?; }
            }
        }
        Ok(())
    }

    /// The configured local colony; hosted configurations resolve by each JWT issuer.
    pub fn colony(&self, key: &str) -> Option<Arc<Colony>> {
        self.state.colonies.get(key).cloned()
    }

    fn observe(&self, key: &str, revocation: DeviceRevocation) -> Result<()> {
        self.colony(key).context("revocation bus colony is not configured")?.revoke(revocation)
    }

    async fn js(&self) -> ApiResult<Option<&async_nats::jetstream::Context>> {
        if let Some(js) = self.state.js.get() {
            return Ok(Some(js));
        }
        if let Some(bus) = &self.state.bus {
            return bus.connect().await.map(Some).map_err(|error| {
                tracing::error!(%error, "connecting service JetStream");
                failure(ErrorCode::Unavailable)
            });
        }
        Ok(None)
    }

    async fn request(&self, request: Request<hyper::body::Incoming>) -> Response<Body> {
        let origin = request.headers().get(header::ORIGIN).cloned();
        let mut response = Box::pin(self.handle(request)).await.unwrap_or_else(problem);
        response.headers_mut().insert("ants-version", HeaderValue::from_static(env!("CARGO_PKG_VERSION")));
        if let Ok(value) = HeaderValue::from_str(&api::PROTOCOL.to_string()) {
            response.headers_mut().insert("ants-protocol", value);
        }
        if let Some(origin) = origin.as_ref().and_then(|v| v.to_str().ok())
            && self.state.origins.contains(origin)
        {
            cors(response.headers_mut(), origin);
        }
        response
    }

    async fn handle(&self, request: Request<hyper::body::Incoming>) -> ApiResult<Response<Body>> {
        let (head, body) = request.into_parts();
        let path = head.uri.path_and_query().map_or(head.uri.path(), |value| value.as_str());
        if head.method == Method::OPTIONS {
            return Ok(empty(StatusCode::NO_CONTENT));
        }
        if !api::canonical_path(path) {
            return Err(failure(ErrorCode::InvalidRequest));
        }
        let route = api::route(head.method.as_str(), path).ok_or_else(|| failure(ErrorCode::NotFound))?;
        let colony = colony_path(path);
        if route.policy.auth == Auth::None && route.path == "/v1/version" {
            return json(api::Version {
                release: env!("CARGO_PKG_VERSION").into(),
                protocol: api::PROTOCOL,
                min_protocol: api::MIN_PROTOCOL,
                server: "ants-server".into(),
                colony: (self.state.colonies.len() == 1).then(|| self.state.colonies.keys().next().cloned()).flatten(),
            });
        }
        if let Some(version) = head.headers.get("ants-protocol") {
            let version = version
                .to_str()
                .ok()
                .and_then(|v| v.parse::<u32>().ok())
                .ok_or_else(|| failure(ErrorCode::InvalidRequest))?;
            if version > api::PROTOCOL || version < api::MIN_PROTOCOL {
                return Err(Box::new(Problem::version(version, api::PROTOCOL, api::MIN_PROTOCOL)));
            }
        }
        let known = colony.and_then(|key| self.colony(key));
        if colony.is_some() && known.is_none() {
            return Err(failure(ErrorCode::NotFound));
        }
        if route.path.contains("/registrations") {
            if head.method == Method::POST
                && (route.path.ends_with("/registrations") || route.path.ends_with("/decision"))
            {
                idempotency(&head.headers)?;
            }
            return self.registration_route(route, &head, path, body, colony).await;
        }
        if route.policy.auth == Auth::Device {
            let body = body.collect().await.map_err(|_| failure(ErrorCode::InvalidRequest))?.to_bytes();
            let (principal, colony) = self.authenticate(&head, path, &body, route)?;
            if let Some(path_colony) = colony_path(path)
                && path_colony != colony.key
            {
                return Err(failure(ErrorCode::NotFound));
            }
            if !route.allows(Some(principal.role)) {
                return Err(failure(ErrorCode::Forbidden));
            }
            return self.dispatch(route, path, &head, &body, &principal, &colony).await;
        } else if route.policy.auth == Auth::Directory {
            return Err(failure(ErrorCode::Unavailable));
        }
        Err(failure(ErrorCode::Unavailable))
    }

    async fn dispatch(
        &self,
        route: &Route,
        path: &str,
        head: &hyper::http::request::Parts,
        body: &[u8],
        principal: &Principal,
        colony: &Arc<Colony>,
    ) -> ApiResult<Response<Body>> {
        let fingerprint = idempotency_body(head.method.as_str(), path, body);
        let idempotency = if matches!(head.method, Method::POST | Method::PUT | Method::DELETE) {
            let key = idempotency(&head.headers)?;
            colony.idempotency(principal, key, &fingerprint)?;
            Some(key)
        } else {
            None
        };
        let held = idempotency.map(|key| colony.inflight(key));
        let _held = if let Some(held) = held { Some(held.lock_owned().await) } else { None };
        if let Some(key) = idempotency {
            colony.idempotency(principal, key, &fingerprint)?;
        }
        if let Some(key) = idempotency
            && !tasks::keeper_route(route)
            && let Some(mut result) = colony.response(key)
        {
            colony.fence(principal, colony.epoch())?;
            if let Ok(value) = HeaderValue::from_str(&colony.epoch().to_string()) {
                result.headers_mut().insert("ants-authz-epoch", value);
            }
            return Ok(result);
        }
        if let Some(path_human) = path_human(path)
            && route.policy.row == Some(api::RowRule::Human)
            && !principal.owns(&decode(path_human))
        {
            return Err(failure(ErrorCode::NotYours));
        }
        if let Some(capability) = route.policy.capability
            && !principal.capabilities().contains(&capability)
        {
            return Err(failure(ErrorCode::CapabilityMissing));
        }
        if let Some(sender) = sender(body, route)
            && sender != principal.user.id.as_str()
        {
            return Err(failure(ErrorCode::NotYours));
        }
        let prior = prior_trail_answer(colony, principal, idempotency, path, &fingerprint, trail_route(path))?;
        if let Some(value) = prior {
            return json(value);
        }

        let epoch = colony.epoch();
        let mut result = match self.authorized(route, path, &head.headers, body, principal, colony).await {
            Ok(result) => result,
            Err(value) if idempotency.is_some() && (400..500).contains(&value.status) && value.status != 429 => {
                problem(value)
            }
            Err(value) => return Err(value),
        };
        colony.fence(principal, epoch)?;
        remember_idempotency(colony, principal, idempotency, path, &fingerprint, &result, trail_route(path))?;
        if let Some(key) = idempotency {
            if !tasks::keeper_route(route) {
                let (parts, result_body) = result.into_parts();
                let response_body =
                    result_body.collect().await.map_err(|_| failure(ErrorCode::Unavailable))?.to_bytes();
                result = Response::from_parts(parts, Body::new(Full::new(response_body.clone())));
                if result.status().is_success()
                    || (400..500).contains(&result.status().as_u16())
                        && result.status() != StatusCode::TOO_MANY_REQUESTS
                {
                    colony.remember_response(principal, key, &result, response_body.to_vec(), &fingerprint).map_err(
                        |error| {
                            tracing::error!(%error, "persisting service response");
                            failure(ErrorCode::Unavailable)
                        },
                    )?;
                }
            } else {
                colony.remember_idempotency(principal, key, body).map_err(|error| {
                    tracing::error!(%error, "persisting service idempotency");
                    failure(ErrorCode::Unavailable)
                })?;
            }
        }
        if let Ok(value) = HeaderValue::from_str(&colony.epoch().to_string()) {
            result.headers_mut().insert("ants-authz-epoch", value);
        }
        Ok(result)
    }

    fn authenticate(
        &self,
        head: &hyper::http::request::Parts,
        path: &str,
        body: &[u8],
        route: &Route,
    ) -> ApiResult<(Principal, Arc<Colony>)> {
        let headers = &head.headers;
        let jwt = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Ants-Device "))
            .ok_or_else(|| failure(ErrorCode::Unauthenticated))?;
        let (claims, _) = verified_jwt(jwt).map_err(|_| failure(ErrorCode::BadSignature))?;
        let colony = self.colony(&claims.iss).ok_or_else(|| failure(ErrorCode::NotFound))?;
        let principal = Principal::verify(jwt, &colony.key, headers, head.method.as_str(), path, body, Utc::now())?;
        colony.check(&principal)?;
        colony.nonce(&principal, headers.get("x-ants-nonce").and_then(|v| v.to_str().ok()).unwrap_or_default())?;
        if route.policy.auth != Auth::Device {
            return Err(failure(ErrorCode::Forbidden));
        }
        Ok((principal, colony))
    }

    async fn authorized(
        &self,
        route: &Route,
        path: &str,
        headers: &HeaderMap,
        body: &[u8],
        principal: &Principal,
        colony: &Arc<Colony>,
    ) -> ApiResult<Response<Body>> {
        match (route.method, route.path) {
            ("POST", "/v1/colonies/{c}/renewals") => {
                let request: ants_proto::RenewRequest =
                    serde_json::from_slice(body).map_err(|_| failure(ErrorCode::InvalidRequest))?;
                if request.name != principal.user.id.as_str()
                    || request.current
                        != headers
                            .get(header::AUTHORIZATION)
                            .and_then(|v| v.to_str().ok())
                            .and_then(|v| v.strip_prefix("Ants-Device "))
                            .unwrap_or_default()
                {
                    return Err(failure(ErrorCode::NotYours));
                }
                json(self.renewal(&request).await?)
            }
            ("GET" | "PUT", "/v1/colonies/{c}/device-keys" | "/v1/colonies/{c}/device-keys/{human}/{device}") => {
                self.device_keys(route, path, body, principal, colony).await
            }
            ("GET", "/v1/colonies/{c}/session") => json(api::Session {
                principal: principal.cursor(),
                roles: vec![principal.role],
                capabilities: principal.capabilities(),
                server_time: Utc::now(),
            }),
            ("GET", "/v1/colonies/{c}/health") => json(api::Health {
                stores: serde_json::json!({}),
                outbox: serde_json::json!({}),
                ingester: serde_json::json!({}),
                daemons: Vec::new(),
                revocations: Vec::new(),
            }),
            ("POST", "/v1/colonies/{c}/revocations") => {
                let revocation: DeviceRevocation =
                    serde_json::from_slice(body).map_err(|_| failure(ErrorCode::InvalidRequest))?;
                let key =
                    nkeys::KeyPair::from_public_key(&revocation.key).map_err(|_| failure(ErrorCode::InvalidRequest))?;
                if key.key_pair_type() != nkeys::KeyPairType::User || revocation.revoked_at == 0 {
                    return Err(failure(ErrorCode::InvalidRequest));
                }
                if let Some(epoch) = colony.answer(idempotency(headers)?) {
                    return json(DeviceRevocation { epoch: Some(epoch), ..revocation });
                }
                colony.revoke(revocation.clone()).map_err(|error| {
                    tracing::error!(%error, "persisting a revocation report");
                    failure(ErrorCode::Unavailable)
                })?;
                json(DeviceRevocation { epoch: Some(colony.epoch()), ..revocation })
            }
            _ if tasks::is_route(route) => tasks::route(self, route, path, headers, body, principal, colony).await,
            ("GET", "/v1/colonies/{c}/events") => self.events(route, path, headers, principal, colony).await,
            (
                "GET",
                "/v1/colonies/{c}/messages"
                | "/v1/colonies/{c}/threads/{t}/messages"
                | "/v1/colonies/{c}/channels/{name}/messages"
                | "/v1/colonies/{c}/inbox",
            ) => self.history(route, path, principal).await,
            _ if trail_route(path) || route.path == "/v1/colonies/{c}/threads/{t}/trail-runs" => {
                self.trails(route, path, headers, body, principal, colony).await
            }
            (
                "GET" | "POST" | "PUT",
                "/v1/colonies/{c}/ants"
                | "/v1/colonies/{c}/moves"
                | "/v1/colonies/{c}/ants/moves"
                | "/v1/colonies/{c}/ants/{name}"
                | "/v1/colonies/{c}/ants/{name}/avatar"
                | "/v1/colonies/{c}/ants/{name}/settings"
                | "/v1/colonies/{c}/ants/{name}/memories"
                | "/v1/colonies/{c}/ants/{name}/orders"
                | "/v1/colonies/{c}/ants/{name}/queue"
                | "/v1/colonies/{c}/humans"
                | "/v1/colonies/{c}/ants/{name}/orders/{id}/repeat"
                | "/v1/colonies/{c}/humans/{name}"
                | "/v1/colonies/{c}/identities"
                | "/v1/colonies/{c}/teams"
                | "/v1/colonies/{c}/teams/repair"
                | "/v1/colonies/{c}/machines"
                | "/v1/colonies/{c}/settings"
                | "/v1/colonies/{c}/admin-orders"
                | "/v1/colonies/{c}/admin-orders/{id}",
            ) => self.colony_route(route, path, headers, body, principal, colony).await,
            _ if route.assistant() || route.path.starts_with("/v1/colonies/{c}/spend") => {
                self.colony_route(route, path, headers, body, principal, colony).await
            }
            _ => Box::pin(messaging::handle(route, path, headers, body, principal, &self.state)).await,
        }
    }

    async fn history(&self, route: &Route, path: &str, principal: &Principal) -> ApiResult<Response<Body>> {
        if route.path == "/v1/colonies/{c}/messages"
            && path.split_once('?').is_some_and(|(_, params)| {
                params.split('&').any(|part| {
                    !["before", "after", "cursor", "limit"]
                        .contains(&decode(part.split('=').next().unwrap_or_default()).as_str())
                })
            })
        {
            return Err(failure(ErrorCode::InvalidRequest));
        }
        let parts = path.split('?').next().unwrap_or_default().split('/').collect::<Vec<_>>();
        let scope = match route.path {
            "/v1/colonies/{c}/threads/{t}/messages" => format!("thread:{}", parts[5]),
            "/v1/colonies/{c}/channels/{name}/messages" => format!("channel:{}", parts[5]),
            "/v1/colonies/{c}/inbox" => {
                format!("inbox:{}", principal.assistant_of.as_ref().unwrap_or(&principal.user.id))
            }
            _ => "messages".into(),
        };
        let scope = api::Scope::new(scope).map_err(failure)?;
        let before = query(path, "before");
        let after = query(path, "after");
        let cursor = query(path, "cursor");
        if query(path, "limit").len() > 1
            || before.len() > 1
            || after.len() > 1
            || cursor.len() > 1
            || [!before.is_empty(), !after.is_empty(), !cursor.is_empty()].into_iter().filter(|v| *v).count() > 1
        {
            return Err(failure(ErrorCode::InvalidRequest));
        }
        let thread = route.path == "/v1/colonies/{c}/threads/{t}/messages";
        let inbox = route.path == "/v1/colonies/{c}/inbox";
        if (thread || inbox)
            && before.is_empty()
            && ((thread
                && cursor.iter().all(|value| value.parse::<u64>().is_ok())
                && after.iter().all(|value| value.parse::<u64>().is_ok()))
                || (inbox && after.is_empty() && cursor.iter().all(|value| value.parse::<u64>().is_ok())))
        {
            let _ = messaging::limit(path)?;
            return Box::pin(messaging::handle(route, path, &HeaderMap::new(), &[], principal, &self.state)).await;
        }
        let limit = match query(path, "limit").as_slice() {
            [] => 100,
            [value] => value
                .parse::<usize>()
                .ok()
                .filter(|limit| (1..=100).contains(limit))
                .ok_or_else(|| failure(ErrorCode::InvalidRequest))?,
            _ => return Err(failure(ErrorCode::InvalidRequest)),
        };
        let before = match before.as_slice() {
            [] => None,
            [value] => Some(Uuid::parse_str(value).map_err(|_| failure(ErrorCode::InvalidRequest))?),
            _ => return Err(failure(ErrorCode::InvalidRequest)),
        };
        let cursor = match cursor.as_slice() {
            [] => None,
            [value] => Some(decode(value)),
            _ => return Err(failure(ErrorCode::InvalidRequest)),
        };
        let after = match after.as_slice() {
            [] => None,
            [value] if thread => Some(Uuid::parse_str(value).map_err(|_| failure(ErrorCode::InvalidRequest))?),
            _ => return Err(failure(ErrorCode::InvalidRequest)),
        };
        let (cursor_before, cursor_after) = match cursor.as_deref() {
            None => (None, None),
            Some(value) => match value.strip_prefix("after:") {
                Some(value) => (None, Some(Uuid::parse_str(value).map_err(|_| failure(ErrorCode::InvalidRequest))?)),
                None => (Some(Uuid::parse_str(value).map_err(|_| failure(ErrorCode::InvalidRequest))?), None),
            },
        };
        let connected = if self.state.js.get().is_none() {
            match &self.state.bus {
                Some(bus) => Some(bus.connect().await.map_err(|_| failure(ErrorCode::Unavailable))?),
                None => None,
            }
        } else {
            None
        };
        let page = events::history(
            self.state.js.get().or(connected),
            &scope,
            principal,
            before.or(cursor_before),
            after.or(cursor_after),
            limit,
        )
        .await
        .map_err(|error| {
            tracing::error!(%error, "reading service message history");
            failure(ErrorCode::Unavailable)
        })?;
        json(page)
    }

    async fn colony_route(
        &self,
        route: &Route,
        path: &str,
        headers: &HeaderMap,
        body: &[u8],
        principal: &Principal,
        colony: &Arc<Colony>,
    ) -> ApiResult<Response<Body>> {
        let bus = self.state.bus.as_ref().ok_or_else(|| failure(ErrorCode::Unavailable))?;
        if bus.colony != colony.key {
            return Err(failure(ErrorCode::Unavailable));
        }
        let js = bus.connect().await.map_err(|error| {
            tracing::error!(%error, "connecting the HTTP service to the colony");
            failure(ErrorCode::Unavailable)
        })?;
        let client = bus.client().await.map_err(|error| {
            tracing::error!(%error, "connecting the HTTP service to the colony");
            failure(ErrorCode::Unavailable)
        })?;
        routes::handle(
            route,
            path,
            headers,
            body,
            routes::Routes { principal, colony, client, js, domain: bus.js_domain.as_ref() },
        )
        .await
    }

    async fn events(
        &self,
        route: &Route,
        path: &str,
        headers: &HeaderMap,
        principal: &Principal,
        colony: &Arc<Colony>,
    ) -> ApiResult<Response<Body>> {
        tokio::time::timeout(Duration::from_secs(3), self.events_inner(route, path, headers, principal, colony))
            .await
            .map_err(|_| failure(ErrorCode::Unavailable))?
    }

    async fn events_inner(
        &self,
        route: &Route,
        path: &str,
        headers: &HeaderMap,
        principal: &Principal,
        colony: &Arc<Colony>,
    ) -> ApiResult<Response<Body>> {
        let values = query(path, "scope");
        let scopes = values.iter().map(|v| decode(v)).collect::<Vec<_>>();
        let scopes = api::scopes(&scopes.iter().map(String::as_str).collect::<Vec<_>>()).map_err(failure)?;
        for scope in &scopes {
            tasks::validate_scope(scope)?;
        }
        if scopes.is_empty() || scopes.iter().collect::<std::collections::HashSet<_>>().len() != scopes.len() {
            return Err(failure(ErrorCode::InvalidRequest));
        }
        if scopes.is_empty()
            || scopes.iter().any(|scope| {
                !route.allows_scope_for(
                    principal.role,
                    scope.as_str(),
                    principal.user.id.as_str(),
                    principal.assistant_of.as_ref().map(ants_proto::UserId::as_str),
                )
            })
        {
            return Err(failure(ErrorCode::Forbidden));
        }
        let stream = event_stream(path)?;
        if query(path, "stream").len() != 1 {
            return Err(failure(ErrorCode::InvalidRequest));
        }
        let following = events::presence::following(path, principal)?;
        if scopes.iter().any(|scope| trails::is_trail_scope(scope.as_str())) && !scopes.iter().any(tasks::is_scope) {
            return self.trail_events(path, headers, principal, colony, following).await;
        }
        self.event_sources(&scopes).await?;
        let cursor = headers
            .get("last-event-id")
            .map(|id| id.to_str().map_err(|_| failure(ErrorCode::InvalidCursor)))
            .transpose()?;
        events::validate_cursor(&self.state, colony, principal, cursor)?;
        let js = self.js().await?;
        let (receiver, opened) =
            colony.open_stream(principal, stream, scopes.iter().any(|scope| scope.as_str() == "revocations"))?;
        let presence = colony.follow(js, principal, stream, opened, following).await?;
        if cursor.is_some() {
            self.state.metrics.replay();
        }
        let result =
            events::open(colony, js, self.state.keeper.get(), principal, cursor, &self.state, scopes, opened).await;
        let (initial, live) = match result {
            Ok(value) => value,
            Err(error) => {
                colony.close_stream(principal, stream, opened);
                events::presence::release(presence).await;
                return Err(error);
            }
        };
        self.state.metrics.open();
        let (out, input) = tokio::sync::mpsc::unbounded_channel();
        let size = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let drain = std::sync::Arc::new(tokio::sync::Notify::new());
        let body = EventBody {
            input,
            size: size.clone(),
            drain: drain.clone(),
            stop: self.stop.subscribe(),
            colony: colony.clone(),
            principal: principal.clone(),
            stream,
            opened,
            receiver: receiver.clone(),
        };
        let engine = events::Engine::new(
            colony.clone(),
            principal.clone(),
            receiver,
            live,
            initial,
            out,
            (size, drain),
            self.state.keeper.get().cloned(),
            presence,
        );
        tokio::spawn(engine.run());
        let body = Body::new(StreamBody::new(body.stream()));
        let mut response = Response::new(body);
        *response.status_mut() = StatusCode::OK;
        response.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static("text/event-stream"));
        response.headers_mut().insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
        Ok(response)
    }

    async fn event_sources(&self, scopes: &[api::Scope]) -> ApiResult<()> {
        if scopes.iter().any(|scope| trails::is_trail_scope(scope.as_str())) && scopes.iter().any(tasks::is_scope) {
            self.start_progress().await.map_err(|error| {
                tracing::error!(%error, "starting durable trail progress for mixed SSE");
                failure(ErrorCode::Unavailable)
            })?;
        }
        if self.state.js.get().is_none()
            && let Some(bus) = &self.state.bus
        {
            let js = bus.connect().await.map_err(|error| {
                tracing::error!(%error, "connecting service event sources");
                failure(ErrorCode::Unavailable)
            })?;
            let _ = self.state.js.set(js.clone());
        }
        Ok(())
    }
}

type MessagingPrevious = std::collections::HashMap<String, std::collections::HashMap<String, api::Entity>>;

#[derive(Default)]
struct LiveState {
    cursor: Option<String>,
    home: MessagingPrevious,
    resets: std::collections::HashSet<String>,
}

#[derive(serde::Deserialize)]
struct FrameScope {
    scope: api::Scope,
}

impl LiveState {
    fn new(cursor: Option<&str>, frames: &[String]) -> std::result::Result<Self, serde_json::Error> {
        let mut live = Self { cursor: cursor.map(str::to_owned), ..Self::default() };
        for frame in frames {
            if let Some(id) = frame.lines().find_map(|line| line.strip_prefix("id: ")) {
                live.cursor = Some(id.to_owned());
            }
            if frame.lines().any(|line| line == "event: snapshot") {
                let data = frame.lines().find_map(|line| line.strip_prefix("data: ")).unwrap_or_default();
                if serde_json::from_str::<FrameScope>(data)?.scope.as_str().starts_with("home:") {
                    let snapshot: api::Snapshot = serde_json::from_str(data)?;
                    live.home.insert(
                        snapshot.scope.to_string(),
                        snapshot.entities.into_iter().map(|e| (e.key.clone(), e)).collect(),
                    );
                }
            }
        }
        Ok(live)
    }

    fn forward(&mut self, frame: String) -> std::result::Result<Vec<String>, serde_json::Error> {
        if let Some(id) = frame.lines().find_map(|line| line.strip_prefix("id: ")) {
            self.cursor = Some(id.to_owned());
        }
        let event = frame.lines().find_map(|line| line.strip_prefix("event: "));
        if !matches!(event, Some("resync_required" | "snapshot")) {
            return Ok(vec![frame]);
        }
        let data = frame.lines().find_map(|line| line.strip_prefix("data: ")).unwrap_or_default();
        if event == Some("resync_required") {
            let resync: api::ResyncRequired = serde_json::from_str(data)?;
            if resync.scope.as_str().starts_with("home:") {
                self.home.remove(resync.scope.as_str());
                self.resets.insert(resync.scope.to_string());
            }
            return Ok(vec![frame]);
        }
        if !serde_json::from_str::<FrameScope>(data)?.scope.as_str().starts_with("home:") {
            return Ok(vec![frame]);
        }
        let snapshot: api::Snapshot = serde_json::from_str(data)?;
        let old = self.home.entry(snapshot.scope.to_string()).or_default();
        if self.resets.remove(snapshot.scope.as_str()) || snapshot.entities.is_empty() {
            *old = snapshot.entities.into_iter().map(|e| (e.key.clone(), e)).collect();
            return Ok(vec![frame]);
        }
        let mut forwarded = Vec::new();
        for entity in snapshot.entities {
            if old.get(&entity.key).is_none_or(|prior| prior.rev != entity.rev || prior.body != entity.body) {
                let event = api::Event::Change(api::Change {
                    scope: snapshot.scope.clone(),
                    kind: entity.kind,
                    key: entity.key.clone(),
                    rev: entity.rev,
                    op: api::ChangeOp::Put,
                    body: entity.body.clone(),
                });
                forwarded.push(event.frame(self.cursor.as_deref())?);
            }
            old.insert(entity.key.clone(), entity);
        }
        Ok(forwarded)
    }
}

fn event_stream(path: &str) -> ApiResult<uuid::Uuid> {
    query(path, "stream")
        .into_iter()
        .next()
        .and_then(|id| uuid::Uuid::parse_str(id).ok())
        .ok_or_else(|| failure(ErrorCode::InvalidRequest))
}

fn idempotency(headers: &HeaderMap) -> ApiResult<Uuid> {
    let value = headers.get("idempotency-key").and_then(|v| v.to_str().ok());
    value
        .and_then(|key| Uuid::parse_str(key).ok())
        .filter(|key| Some(key.to_string().as_str()) == value)
        .ok_or_else(|| failure(ErrorCode::InvalidRequest))
}

fn trail_route(path: &str) -> bool {
    path.split('?')
        .next()
        .unwrap_or(path)
        .split('/')
        .nth(4)
        .is_some_and(|area| matches!(area, "trails" | "trail-runs" | "trail-map"))
}

fn idempotency_body(method: &str, path: &str, body: &[u8]) -> Vec<u8> {
    let plain = path.split('?').next().unwrap_or(path);
    if plain.split('/').nth(4) == Some("channels")
        || plain.split('/').nth(4) == Some("boards") && matches!(method, "POST" | "PUT")
    {
        let mut effective = method.as_bytes().to_vec();
        effective.push(0);
        effective.extend_from_slice(plain.as_bytes());
        effective.push(0);
        effective.extend_from_slice(body);
        effective
    } else {
        trail_body(path, body)
    }
}

fn trail_body(path: &str, body: &[u8]) -> Vec<u8> {
    let (plain, _) = path.split_once('?').unwrap_or((path, ""));
    let tip_retire = plain.split('/').nth(4) == Some("trails") && plain.ends_with("/retire");
    if plain.split('/').nth(4) == Some("trail-map")
        || plain.split('/').nth(4) == Some("trail-runs") && plain.ends_with("/rate")
        || tip_retire
        || plain.split('/').nth(4) == Some("ants") && plain.ends_with("/avatar")
    {
        let mut effective = plain.as_bytes().to_vec();
        effective.push(0);
        if tip_retire {
            effective.extend_from_slice(query(path, "writer").first().unwrap_or(&"").as_bytes());
            effective.push(0);
        }
        effective.extend_from_slice(body);
        effective
    } else {
        body.to_vec()
    }
}

fn prior_trail_answer(
    colony: &Colony,
    principal: &Principal,
    id: Option<Uuid>,
    path: &str,
    body: &[u8],
    trail_route: bool,
) -> ApiResult<Option<serde_json::Value>> {
    if trail_route && let Some(id) = id {
        return colony.trail_answer(id, principal, path.split('?').next().unwrap_or(path), body);
    }
    Ok(None)
}

fn remember_idempotency(
    colony: &Colony,
    principal: &Principal,
    id: Option<Uuid>,
    path: &str,
    body: &[u8],
    result: &Response<Body>,
    trail_route: bool,
) -> ApiResult<()> {
    if let Some(key) = id
        && let Some(value) = result.extensions().get::<serde_json::Value>().cloned()
        && trail_route
        && result.status().is_success()
    {
        colony.remember_trail(key, principal, path.split('?').next().unwrap_or(path), body, value).map_err(
            |error| {
                tracing::error!(%error, "persisting a trail answer");
                failure(ErrorCode::Unavailable)
            },
        )?;
    }
    Ok(())
}

fn colony_path(path: &str) -> Option<&str> {
    let mut parts = path.split('/');
    (parts.nth(1) == Some("v1") && parts.next() == Some("colonies")).then(|| parts.next()).flatten()
}

fn path_human(path: &str) -> Option<&str> {
    let parts: Vec<_> = path.split('/').collect();
    if parts.get(4) == Some(&"home")
        || parts.get(4) == Some(&"thread-states")
        || parts.get(4) == Some(&"notifications")
        || parts.get(4) == Some(&"humans") && parts.get(6) == Some(&"assistant")
    {
        parts.get(5).copied()
    } else {
        None
    }
}

fn sender(body: &[u8], route: &Route) -> Option<String> {
    if body.is_empty() || route.request.is_none() {
        return None;
    }
    let value: serde_json::Value = serde_json::from_slice(body).ok()?;
    if route.request == Some("AdminOrder") {
        return value.get("admin")?.as_str().map(str::to_owned);
    }
    let field = match route.request? {
        "Envelope" | "Message" | "WritableMessage" => "from",
        "TaskRequest" | "QueueRequest" | "QueueOperation" | "MemoriesRequest" | "TrailRequest" => "by",
        "ChannelAdminRequest" | "TeamAdminRequest" | "SaveTrailRequest" | "ReactionsRequest" => "ant",
        _ => return None,
    };
    value.get(field).and_then(serde_json::Value::as_str).map(str::to_owned)
}

fn decode(value: &str) -> String {
    let mut out = Vec::new();
    let mut bytes = value.bytes();
    while let Some(byte) = bytes.next() {
        if byte == b'%' {
            if let (Some(hi), Some(lo)) = (bytes.next(), bytes.next())
                && let (Some(hi), Some(lo)) = (char::from(hi).to_digit(16), char::from(lo).to_digit(16))
                && let Ok(byte) = u8::try_from(hi * 16 + lo)
            {
                out.push(byte);
            }
        } else {
            out.push(byte);
        }
    }
    String::from_utf8(out).unwrap_or_default()
}

fn query<'a>(path: &'a str, key: &str) -> Vec<&'a str> {
    path.split_once('?').map_or_default(|(_, query)| {
        query
            .split('&')
            .filter_map(|part| {
                let (name, value) = part.split_once('=')?;
                (name == key).then_some(value)
            })
            .collect()
    })
}

fn json<T: serde::Serialize>(value: T) -> ApiResult<Response<Body>> {
    let bytes = serde_json::to_vec(&value).map_err(|_| failure(ErrorCode::Unavailable))?;
    let mut response = Response::new(Body::new(Full::new(Bytes::copy_from_slice(&bytes))));
    response
        .extensions_mut()
        .insert(serde_json::from_slice::<serde_json::Value>(&bytes).map_err(|_| failure(ErrorCode::Unavailable))?);
    response.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
    response.headers_mut().insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    Ok(response)
}

fn empty(status: StatusCode) -> Response<Body> {
    let mut response = Response::new(Body::new(Full::new(Bytes::new())));
    *response.status_mut() = status;
    response
}

fn problem(problem: Box<Problem>) -> Response<Body> {
    let status = StatusCode::from_u16(problem.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let retry = problem.code.retry();
    let mut response = json(*problem).unwrap_or_else(|_| empty(StatusCode::INTERNAL_SERVER_ERROR));
    *response.status_mut() = status;
    response.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static("application/problem+json"));
    if retry {
        response.headers_mut().insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
    }
    response
}

fn cors(headers: &mut HeaderMap, origin: &str) {
    if let Ok(value) = HeaderValue::from_str(origin) {
        headers.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, value);
    }
    headers.insert(header::VARY, HeaderValue::from_static("Origin"));
    headers.insert(header::ACCESS_CONTROL_ALLOW_HEADERS, HeaderValue::from_static("Authorization, Content-Type, X-Ants-Timestamp, X-Ants-Nonce, X-Ants-Signature, Idempotency-Key, If-Match, Last-Event-ID, Ants-Protocol, Ants-Version"));
    headers.insert(header::ACCESS_CONTROL_ALLOW_METHODS, HeaderValue::from_static("GET, POST, PUT, DELETE"));
    headers.insert(
        header::ACCESS_CONTROL_EXPOSE_HEADERS,
        HeaderValue::from_static("ETag, Ants-Version, Ants-Protocol, Retry-After, Location"),
    );
    headers.insert(header::ACCESS_CONTROL_MAX_AGE, HeaderValue::from_static("600"));
}
#[cfg(test)]
mod operator_tests {
    use super::leading;

    #[test]
    fn global_operator_flags_do_not_hide_the_service_command() {
        let args = |values: &[&str]| values.iter().map(|value| (*value).to_owned()).collect::<Vec<_>>().into_iter();
        assert_eq!(leading(args(&[])), (None, Vec::new()));
        assert_eq!(
            leading(args(&["--nats", "nats://hub", "--creds=a.creds", "--js-domain", "hub", "host", "signer"])),
            (Some("host".to_owned()), vec!["signer".to_owned()]),
        );
        assert_eq!(leading(args(&["--colony=missing", "--help"])), (Some("--help".to_owned()), Vec::new()),);
    }
}
