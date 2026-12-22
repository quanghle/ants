//! Optional private operator listener. Require a valid client chain and one assigned URI subject alternative name.

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context as _, Result, ensure};
use serde::Deserialize;
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject as _};
use tokio_rustls::rustls::{RootCertStore, ServerConfig, server::WebPkiClientVerifier};

use super::{config::Role, rpc, service::Operator};

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::host) struct Config {
    listen: SocketAddr,
    cert: PathBuf,
    key: PathBuf,
    client_ca: PathBuf,
    peers: Vec<Peer>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Peer {
    uri: String,
    role: Role,
}

pub(in crate::host) struct Listener {
    socket: TcpListener,
    auth: Auth,
}

#[derive(Clone)]
struct Auth {
    acceptor: TlsAcceptor,
    roles: Arc<HashMap<String, Role>>,
}

pub(in crate::host) fn private(ip: IpAddr) -> bool {
    ip.is_loopback()
        || match ip {
            IpAddr::V4(v4) => v4.is_private(),
            IpAddr::V6(v6) => v6.is_unique_local(),
        }
}

pub(in crate::host) fn certificates(path: &Path) -> Result<Vec<CertificateDer<'static>>> {
    let certs = CertificateDer::pem_file_iter(path)?.collect::<Result<Vec<_>, _>>()?;
    ensure!(!certs.is_empty(), "no certificates in {}", path.display());
    Ok(certs)
}

impl Config {
    pub(in crate::host) fn bind(&self, file: &Path) -> Result<Listener> {
        let auth = self.auth(file)?;
        let socket = std::net::TcpListener::bind(self.listen).context("binding private mTLS listener")?;
        socket.set_nonblocking(true)?;
        Ok(Listener { socket: TcpListener::from_std(socket)?, auth })
    }

    fn auth(&self, file: &Path) -> Result<Auth> {
        ensure!(private(self.listen.ip()), "mtls.listen requires loopback, RFC 1918 or IPv6 ULA");
        ensure!(!self.peers.is_empty(), "missing [[mtls.peers]]");
        let dir = file.parent().unwrap_or(Path::new("."));
        let mut roles = HashMap::new();
        for peer in &self.peers {
            ensure!(
                peer.uri.split_once(':').is_some_and(|(scheme, id)| !scheme.is_empty() && !id.is_empty())
                    && peer.uri.bytes().all(|c| c.is_ascii_graphic()),
                "expected a URI in mtls.peers.uri"
            );
            ensure!(roles.insert(peer.uri.clone(), peer.role).is_none(), "duplicate mTLS peer URI");
        }
        let mut roots = RootCertStore::empty();
        for root in certificates(&dir.join(&self.client_ca))? {
            roots.add(root)?;
        }
        let verifier = WebPkiClientVerifier::builder(Arc::new(roots)).build()?;
        let server = ServerConfig::builder().with_client_cert_verifier(verifier).with_single_cert(
            certificates(&dir.join(&self.cert))?,
            PrivateKeyDer::from_pem_file(dir.join(&self.key))?,
        )?;
        Ok(Auth { acceptor: TlsAcceptor::from(Arc::new(server)), roles: Arc::new(roles) })
    }
}

impl Auth {
    async fn authenticate<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(
        &self,
        stream: S,
    ) -> Result<(tokio_rustls::server::TlsStream<S>, Role)> {
        let stream = tokio::time::timeout(Duration::from_secs(10), self.acceptor.accept(stream)).await??;
        let leaf = stream
            .get_ref()
            .1
            .peer_certificates()
            .and_then(|chain| chain.first())
            .context("missing mTLS certificate")?;
        let role = {
            let cert = webpki::EndEntityCert::try_from(leaf)?;
            let mut names = cert.valid_uri_names();
            let name = names.next().context("missing mTLS peer URI")?;
            ensure!(names.next().is_none(), "multiple mTLS peer URIs");
            self.roles.get(name).copied().context("unassigned mTLS peer")?
        };
        Ok((stream, role))
    }
}

pub(super) async fn serve(listener: Option<Listener>, operator: Arc<Operator>) -> Result<()> {
    serve_with(listener, move |stream, role| rpc::serve_stream(operator.clone(), stream, rpc::Peer::Tls(role))).await
}

/// Authenticate each peer before handing its connection to a service.
pub(in crate::host) async fn serve_with<F, Fut>(listener: Option<Listener>, serve: F) -> Result<()>
where
    F: Fn(tokio_rustls::server::TlsStream<tokio::net::TcpStream>, Role) -> Fut + Clone + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<()>> + Send + 'static,
{
    let Some(listener) = listener else { return std::future::pending().await };
    tracing::info!(address = %listener.socket.local_addr()?, "private mTLS listening");
    loop {
        let (stream, address) = listener.socket.accept().await?;
        let auth = listener.auth.clone();
        let serve = serve.clone();
        tokio::spawn(async move {
            let result: Result<()> = async {
                let (stream, role) = auth.authenticate(stream).await?;
                serve(stream, role).await
            }
            .await;
            if let Err(error) = result {
                tracing::warn!(%address, %error, "private mTLS connection failed");
            }
        });
    }
}

#[cfg(test)]
mod tests;
