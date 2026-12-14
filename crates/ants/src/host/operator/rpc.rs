//! HTTP/1.1 and JSON over a Unix socket or mutual TLS. The kernel supplies the Unix peer UID. The private
//! client CA authenticates the TLS peer's URI SAN. Both transports use the same role checks.
//!
//! - `POST /internal/v1/accounts` `{"host_spec": …, "tier": "personal"|"team"}`: create a colony's accounts.
//! - `PUT /internal/v1/accounts/{bus_pub}` `{"host_spec"?: …, "tier"?: …}`: change them.
//! - `POST /internal/v1/accounts/{bus_pub}/revocations`
//!   `{"bus": [{"key", "revoked_at", "expires_at"?}], "store": […]}`: revoke users.
//! - `DELETE /internal/v1/accounts/{bus_pub}`: delete them.
//! - `GET /internal/v1/accounts/{bus_pub}`: show a colony. `GET /internal/v1/pending-root-deletes`: the deleted
//!   colonies whose claims wait for the root key.

use std::sync::Arc;

use anyhow::{Context as _, Result};
use http_body_util::{BodyExt as _, Full, Limited};
use hyper::body::{Bytes, Incoming};
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use nkeys::{KeyPair, KeyPairType};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::net::UnixStream;

use super::accounts::Revoked;
use super::config::Role;
use super::service::{Failure, Operator};

/// The longest body taken: a revocation request of one account at its most is about 1 MB.
const MAX_BODY: usize = 2 * 1024 * 1024;

/// Serve the requests of one connection, as the peer's user allows.
pub(crate) async fn serve_connection(operator: Arc<Operator>, stream: UnixStream) -> Result<()> {
    let uid = stream.peer_cred().context("reading the peer's credentials")?.uid();
    serve_stream(operator, stream, Peer::Unix(uid)).await
}

#[derive(Clone, Copy)]
pub(super) enum Peer {
    Unix(u32),
    Tls(Role),
}

pub(super) async fn serve_stream(
    operator: Arc<Operator>,
    stream: impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    peer: Peer,
) -> Result<()> {
    let service = service_fn(move |request| {
        let operator = operator.clone();
        async move { Ok::<_, std::convert::Infallible>(handle(&operator, peer, request).await) }
    });
    hyper::server::conn::http1::Builder::new()
        .serve_connection(TokioIo::new(stream), service)
        .await
        .context("serving the connection")
}

pub(in crate::host) fn reply(status: StatusCode, body: &Value) -> Response<Full<Bytes>> {
    let mut response = Response::new(Full::new(Bytes::from(body.to_string())));
    *response.status_mut() = status;
    response
        .headers_mut()
        .insert(hyper::header::CONTENT_TYPE, hyper::header::HeaderValue::from_static("application/json"));
    response
}

pub(in crate::host) fn error(status: StatusCode, kind: &str, message: &str) -> Response<Full<Bytes>> {
    reply(status, &json!({ "error": message, "kind": kind }))
}

fn failed(failure: Failure) -> Response<Full<Bytes>> {
    match failure {
        Failure::Invalid(message) => error(StatusCode::BAD_REQUEST, "invalid", &message),
        Failure::NotFound(message) => error(StatusCode::NOT_FOUND, "not_found", &message),
        Failure::Conflict(message) => error(StatusCode::CONFLICT, "conflict", &message),
        Failure::Unavailable(e) => {
            tracing::warn!("the server did not apply the request: {e:#}");
            error(StatusCode::BAD_GATEWAY, "unavailable", &format!("{e:#}"))
        }
        Failure::Internal(e) => {
            tracing::error!("a request failed: {e:#}");
            error(StatusCode::INTERNAL_SERVER_ERROR, "internal", "the operator failed: see its log")
        }
    }
}

fn done(outcome: &impl serde::Serialize) -> Response<Full<Bytes>> {
    reply(StatusCode::OK, &serde_json::to_value(outcome).unwrap_or(Value::Null))
}

pub(in crate::host) async fn json_body<T: for<'de> Deserialize<'de>>(
    request: Request<Incoming>,
) -> Result<T, Response<Full<Bytes>>> {
    let bytes = Limited::new(request.into_body(), MAX_BODY)
        .collect()
        .await
        .map_err(|_| error(StatusCode::PAYLOAD_TOO_LARGE, "too_large", "the body is over 2 MiB"))?
        .to_bytes();
    serde_json::from_slice(&bytes).map_err(|e| error(StatusCode::BAD_REQUEST, "invalid", &format!("the body: {e}")))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateBody {
    host_spec: Value,
    tier: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateBody {
    host_spec: Option<Value>,
    tier: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RevokeBody {
    #[serde(default)]
    bus: Vec<Revoked>,
    #[serde(default)]
    store: Vec<Revoked>,
}

fn account_key(key: &str) -> Result<(), Response<Full<Bytes>>> {
    match KeyPair::from_public_key(key) {
        Ok(pair) if pair.key_pair_type() == KeyPairType::Account => Ok(()),
        _ => {
            Err(error(StatusCode::BAD_REQUEST, "invalid", &format!("{key} is not the public key of an account (A...)")))
        }
    }
}

/// What a request asks, by its method and path.
enum Route<'a> {
    Create,
    Show(&'a str),
    Update(&'a str),
    Delete(&'a str),
    Revoke(&'a str),
    PendingRootDeletes,
}

impl Route<'_> {
    /// Whether a peer of `role` may ask it: `ants host signer` shows colonies and revokes in them, `ants host
    /// accounts` does everything.
    fn allows(&self, role: Role) -> bool {
        role == Role::Accounts || matches!(self, Self::Show(_) | Self::Revoke(_))
    }
}

fn route<'a>(method: &Method, parts: &[&'a str]) -> Result<Route<'a>, Response<Full<Bytes>>> {
    let known = |m: &Method| m == Method::GET || m == Method::POST || m == Method::PUT || m == Method::DELETE;
    match (method, parts) {
        (&Method::GET, ["internal", "v1", "pending-root-deletes"]) => Ok(Route::PendingRootDeletes),
        (&Method::POST, ["internal", "v1", "accounts"]) => Ok(Route::Create),
        (&Method::GET, ["internal", "v1", "accounts", bus]) => Ok(Route::Show(bus)),
        (&Method::PUT, ["internal", "v1", "accounts", bus]) => Ok(Route::Update(bus)),
        (&Method::DELETE, ["internal", "v1", "accounts", bus]) => Ok(Route::Delete(bus)),
        (&Method::POST, ["internal", "v1", "accounts", bus, "revocations"]) => Ok(Route::Revoke(bus)),
        (m, ["internal", "v1", "accounts" | "pending-root-deletes", ..]) if known(m) => {
            Err(error(StatusCode::METHOD_NOT_ALLOWED, "method", "no such request"))
        }
        _ => Err(error(StatusCode::NOT_FOUND, "not_found", "no such request")),
    }
}

async fn handle(operator: &Arc<Operator>, peer: Peer, request: Request<Incoming>) -> Response<Full<Bytes>> {
    let (uid, role) = match peer {
        Peer::Unix(uid) => (Some(uid), operator.role(uid)),
        Peer::Tls(role) => (None, Some(role)),
    };
    let Some(role) = role else {
        tracing::warn!(uid, "refused a peer that no [[peers]] entry names");
        return error(StatusCode::FORBIDDEN, "forbidden", "this user is not served");
    };
    let path = request.uri().path().to_owned();
    let parts: Vec<&str> = path.trim_matches('/').split('/').collect();
    let route = match route(request.method(), &parts) {
        Ok(route) => route,
        Err(response) => return response,
    };
    if !route.allows(role) {
        tracing::warn!(uid, "refused a request this peer's role does not allow");
        return error(StatusCode::FORBIDDEN, "forbidden", "this service may show colonies and revoke, nothing more");
    }
    if let Route::Show(bus) | Route::Update(bus) | Route::Delete(bus) | Route::Revoke(bus) = route
        && let Err(response) = account_key(bus)
    {
        return response;
    }
    match route {
        Route::PendingRootDeletes => match operator.pending_root_deletes().await {
            Ok(pending) => reply(StatusCode::OK, &json!({ "pending": pending })),
            Err(failure) => failed(failure),
        },
        Route::Create => match json_body::<CreateBody>(request).await {
            Ok(body) => operator.create(&body.host_spec, &body.tier).await.map_or_else(failed, |o| done(&o)),
            Err(response) => response,
        },
        Route::Show(bus) => operator.show(bus).await.map_or_else(failed, |shown| reply(StatusCode::OK, &shown)),
        Route::Update(bus) => match json_body::<UpdateBody>(request).await {
            Ok(body) => operator
                .update(bus, body.host_spec.as_ref(), body.tier.as_deref())
                .await
                .map_or_else(failed, |o| done(&o)),
            Err(response) => response,
        },
        Route::Delete(bus) => operator.delete(bus).await.map_or_else(failed, |o| done(&o)),
        Route::Revoke(bus) => match json_body::<RevokeBody>(request).await {
            Ok(body) => operator.revoke(bus, body.bus, body.store).await.map_or_else(failed, |o| done(&o)),
            Err(response) => response,
        },
    }
}
