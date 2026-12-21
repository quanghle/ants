//! Private HTTP/1.1 for signer lifecycle requests. Accounts peers can call colony routes. KEK rotation is
//! available only to the Unix user running the signer.

use std::net::SocketAddr;
use std::os::unix::fs::{FileTypeExt as _, MetadataExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context as _, Result, ensure};
use http_body_util::{BodyExt as _, Full, Limited};
use hyper::body::{Bytes, Incoming};
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpStream, UnixListener, UnixStream};
use tokio_rustls::{
    TlsConnector,
    rustls::{
        ClientConfig, RootCertStore,
        pki_types::{PrivateKeyDer, ServerName, pem::PemObject as _},
    },
};

use super::{Config, db, directory, issuing, lifecycle, service::Signer};
use crate::host::operator::{
    config::Role,
    mtls,
    rpc::{error, json_body, reply},
};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Debug)]
pub(super) struct Unavailable(pub(super) &'static str);

impl std::fmt::Display for Unavailable {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.0)
    }
}

#[derive(Clone, Copy)]
struct Peer {
    accounts: bool,
    owner: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Rotation {
    id: u32,
}

async fn handle(signer: &Signer, peer: Peer, request: Request<Incoming>) -> Response<Full<Bytes>> {
    if request.method() != Method::POST {
        return error(StatusCode::METHOD_NOT_ALLOWED, "method", "expected POST");
    }
    let path = request.uri().path().to_owned();
    if path == "/internal/v1/rotate-kek" {
        if !peer.owner {
            return error(StatusCode::FORBIDDEN, "forbidden", "rotation requires the signer's Unix user");
        }
        let body: Rotation = match json_body(request).await {
            Ok(body) => body,
            Err(response) => return response,
        };
        return result(signer.db.rotate(body.id).await.map(|()| json!({ "kek_id": body.id })));
    }
    if !peer.accounts {
        return error(StatusCode::FORBIDDEN, "forbidden", "expected an accounts peer");
    }
    if let Some(person) = path.strip_prefix("/internal/v1/persons/").and_then(|path| path.strip_suffix("/revoke")) {
        let person = match person.parse::<ants_proto::accounts::PersonId>() {
            Ok(person) => person,
            Err(_) => return error(StatusCode::BAD_REQUEST, "invalid", "invalid person identifier"),
        };
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct RequestId {
            request_id: ants_proto::Uuid,
        }
        let request: RequestId = match json_body(request).await {
            Ok(request) => request,
            Err(response) => return response,
        };
        return result(signer.revoke_person(person, request.request_id).await);
    }
    let Some((id, operation)) = path.strip_prefix("/internal/v1/colonies/").and_then(|suffix| suffix.split_once('/'))
    else {
        return error(StatusCode::NOT_FOUND, "not_found", "unknown signer operation");
    };
    if id.is_empty() || id.len() > 128 || !id.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_') {
        return error(StatusCode::BAD_REQUEST, "invalid", "invalid colony identifier");
    }
    let _guard = signer.lock(id).await;
    let owned = id.to_owned();
    let db = &signer.db;
    macro_rules! body {
        () => {
            match json_body(request).await {
                Ok(body) => body,
                Err(response) => return response,
            }
        };
    }
    let outcome = match operation {
        "create" => db.run(move |conn, kek| Ok(serde_json::to_value(db::create(conn, kek, &owned)?)?)).await,
        "bootstrap" => signer.bootstrap(id, body!()).await,
        "sign-human" => signer.human(id, body!()).await.and_then(|signed| Ok(serde_json::to_value(signed)?)),
        "sign-service" => {
            let request = body!();
            db.run(move |conn, kek| {
                let tx = conn.transaction()?;
                db::colony(&tx, &owned)?.require_active()?;
                let signed = issuing::service(&tx, kek, &owned, &request)?;
                tx.commit()?;
                Ok(serde_json::to_value(signed)?)
            })
            .await
        }
        "revoke" => signer.revoke(id, body!()).await,
        "drain" => {
            let outcome = db.run(move |conn, _| db::drain(conn, &owned)).await;
            signer.changed();
            outcome.map(|()| json!({}))
        }
        "export" => {
            let request = body!();
            db.run(move |conn, kek| Ok(serde_json::to_value(lifecycle::export(conn, kek, &owned, request)?)?)).await
        }
        "delete" => {
            let outcome = db.run(move |conn, _| db::delete(conn, &owned)).await;
            signer.changed();
            outcome.map(|()| json!({}))
        }
        _ => return error(StatusCode::NOT_FOUND, "not_found", "unknown signer operation"),
    };
    result(outcome)
}

fn result(outcome: Result<Value>) -> Response<Full<Bytes>> {
    match outcome {
        Ok(body) => reply(StatusCode::OK, &body),
        Err(failure) => {
            tracing::warn!(error = %format!("{failure:#}"), "hosted signer request failed");
            if failure.is::<Unavailable>() {
                return error(StatusCode::BAD_GATEWAY, "unavailable", &format!("{failure:#}"));
            }
            if failure.is::<rusqlite::Error>() {
                return error(StatusCode::INTERNAL_SERVER_ERROR, "internal", "signer database failed");
            }
            error(StatusCode::CONFLICT, "signer_failed", &failure.to_string())
        }
    }
}

async fn serve_http(signer: Arc<Signer>, stream: impl AsyncRead + AsyncWrite + Unpin, peer: Peer) -> Result<()> {
    let service = service_fn(move |request| {
        let signer = signer.clone();
        async move {
            let response = tokio::time::timeout(REQUEST_TIMEOUT, handle(&signer, peer, request))
                .await
                .unwrap_or_else(|_| error(StatusCode::GATEWAY_TIMEOUT, "timeout", "signer request timed out"));
            Ok::<_, std::convert::Infallible>(response)
        }
    });
    hyper::server::conn::http1::Builder::new()
        .timer(hyper_util::rt::TokioTimer::new())
        .header_read_timeout(Duration::from_secs(10))
        .serve_connection(TokioIo::new(stream), service)
        .await?;
    Ok(())
}

pub(super) async fn serve_unix(listener: UnixListener, signer: Arc<Signer>, owner: u32) -> Result<()> {
    loop {
        let (stream, _) = listener.accept().await?;
        let uid = stream.peer_cred()?.uid();
        let peer = Peer { accounts: signer.config.accounts_uids.contains(&uid), owner: uid == owner };
        let signer = signer.clone();
        tokio::spawn(async move {
            if let Err(error) = serve_http(signer, stream, peer).await {
                tracing::debug!(%error, "signer Unix connection ended");
            }
        });
    }
}

pub(super) async fn serve(config: Config, file: &Path) -> Result<()> {
    let tls = config.mtls.as_ref().map(|tls| tls.bind(file)).transpose()?;
    let socket = config.socket.clone();
    let signer = Signer::open(config).await?;
    if let Ok(meta) = std::fs::symlink_metadata(&socket) {
        ensure!(meta.file_type().is_socket(), "{} is not a socket", socket.display());
        match UnixStream::connect(&socket).await {
            Ok(_) => anyhow::bail!("a service already listens on {}", socket.display()),
            Err(error) if error.kind() == std::io::ErrorKind::ConnectionRefused => std::fs::remove_file(&socket)?,
            Err(error) => return Err(error).context("checking the previous signer socket"),
        }
    }
    let listener = UnixListener::bind(&socket).with_context(|| format!("binding {}", socket.display()))?;
    std::fs::set_permissions(&socket, std::fs::Permissions::from_mode(0o660))?;
    let owner = std::fs::metadata(&socket)?.uid();
    let secure_signer = signer.clone();
    let secure = mtls::serve_with(tls, move |stream, role| {
        serve_http(secure_signer.clone(), stream, Peer { owner: false, accounts: role == Role::Accounts })
    });
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let outcome = tokio::select! {
        result = secure => result,
        result = serve_unix(listener, signer.clone(), owner) => result,
        result = signer.clone().connections() => result,
        () = directory::run(&signer.config, &signer.db) => Ok(()),
        _ = term.recv() => Ok(()),
        _ = tokio::signal::ctrl_c() => Ok(()),
    };
    let _ = std::fs::remove_file(&socket);
    outcome
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct TlsConfig {
    address: SocketAddr,
    server_name: String,
    ca: PathBuf,
    cert: PathBuf,
    key: PathBuf,
}

impl TlsConfig {
    pub(super) fn resolve(&mut self, dir: &Path) {
        for path in [&mut self.ca, &mut self.cert, &mut self.key] {
            *path = dir.join(&*path);
        }
    }
}

pub(super) enum OperatorClient {
    Unix(PathBuf),
    Tls { address: SocketAddr, server_name: ServerName<'static>, connector: TlsConnector },
}

impl OperatorClient {
    pub(super) fn new(config: &Config) -> Result<Self> {
        if let Some(socket) = &config.operator_socket {
            return Ok(Self::Unix(socket.clone()));
        }
        let tls = config.operator_mtls.as_ref().context("missing operator RPC address")?;
        ensure!(mtls::private(tls.address.ip()), "operator mTLS requires a private or loopback address");
        let mut roots = RootCertStore::empty();
        for root in mtls::certificates(&tls.ca)? {
            roots.add(root)?;
        }
        let client = ClientConfig::builder()
            .with_root_certificates(roots)
            .with_client_auth_cert(mtls::certificates(&tls.cert)?, PrivateKeyDer::from_pem_file(&tls.key)?)?;
        Ok(Self::Tls {
            address: tls.address,
            server_name: tls.server_name.clone().try_into()?,
            connector: TlsConnector::from(Arc::new(client)),
        })
    }

    pub(super) async fn post(&self, path: &str, body: &Value) -> Result<Value> {
        if let Self::Tls { address, server_name, connector } = self {
            return tokio::time::timeout(REQUEST_TIMEOUT, async {
                let stream = connector.connect(server_name.clone(), TcpStream::connect(address).await?).await?;
                post_on(stream, path, body).await
            })
            .await
            .context("operator mTLS RPC timeout")?;
        }
        let Self::Unix(socket) = self else { unreachable!() };
        post(socket, path, body).await
    }
}

pub(super) async fn post(socket: &Path, path: &str, body: &Value) -> Result<Value> {
    tokio::time::timeout(REQUEST_TIMEOUT, async {
        let stream =
            UnixStream::connect(socket).await.with_context(|| format!("connecting to {}", socket.display()))?;
        post_on(stream, path, body).await
    })
    .await
    .context("private RPC timeout")?
}

async fn post_on(stream: impl AsyncRead + AsyncWrite + Unpin, path: &str, body: &Value) -> Result<Value> {
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream)).await?;
    let request = Request::post(path)
        .header(hyper::header::HOST, "localhost")
        .header(hyper::header::CONTENT_TYPE, "application/json")
        .header(hyper::header::CONNECTION, "close")
        .body(Full::new(Bytes::from(serde_json::to_vec(body)?)))?;
    let response = async move {
        let response = sender.send_request(request).await?;
        let status = response.status();
        let bytes = Limited::new(response.into_body(), 2 * 1024 * 1024)
            .collect()
            .await
            .map_err(|error| anyhow::anyhow!("reading private RPC response: {error}"))?
            .to_bytes();
        let value: Value = serde_json::from_slice(&bytes)?;
        ensure!(status.is_success(), "private RPC failed ({status}): {}", value["error"]);
        Ok(value)
    };
    tokio::pin!(response, connection);
    tokio::select! {
        result = &mut response => result,
        done = &mut connection => {
            done?;
            response.await
        }
    }
}

pub(super) async fn rotate(socket: &Path, id: u32) -> Result<()> {
    post(socket, "/internal/v1/rotate-kek", &json!({ "id": id })).await?;
    println!("signer key envelopes rotated to KEK {id}");
    Ok(())
}
