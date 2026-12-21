//! Listener and CORS configuration for `ants-server serve`.

use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context as _, Result, bail};
use serde::Deserialize;
use tokio_rustls::{TlsAcceptor, rustls};

/// The service's `[server]` settings; a local installation names one colony account.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub listen: Option<SocketAddr>,
    pub tls_cert: Option<PathBuf>,
    pub tls_key: Option<PathBuf>,
    #[serde(default)]
    pub allowed_origins: Vec<String>,
    pub colony: Option<String>,
    #[serde(default)]
    pub colonies: HashMap<String, String>,
    pub nats: Option<String>,
    pub creds: Option<PathBuf>,
    pub js_domain: Option<ants_proto::JsDomain>,
    pub state_dir: Option<PathBuf>,
    pub replay_window: Option<String>,
    pub metrics: Option<SocketAddr>,
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        let mut config = Self::parse(&text)?;
        if let Some(parent) = path.parent() {
            for path in [&mut config.tls_cert, &mut config.tls_key, &mut config.creds, &mut config.state_dir] {
                if let Some(value) = path.as_mut()
                    && value.is_relative()
                {
                    *value = parent.join(&*value);
                }
            }
        }
        Ok(config)
    }

    pub fn parse(text: &str) -> Result<Self> {
        let file: toml::Value = toml::from_str(text)?;
        let section = file.get("server").cloned().unwrap_or_else(|| toml::Value::Table(Default::default()));
        let mut config: Self = section.try_into()?;
        if config.nats.is_none() && config.creds.is_some() {
            config.nats = file.get("nats").and_then(toml::Value::as_str).map(str::to_owned);
        }
        if config.js_domain.is_none() {
            config.js_domain = file.get("js_domain").and_then(toml::Value::as_str).map(str::parse).transpose()?;
        }
        if config.creds.is_some() != config.nats.is_some() {
            bail!("[server] nats and creds must be set together to watch bus revocations");
        }
        if config.colony.as_deref().is_some_and(|key| !account_key(key)) {
            bail!("[server] colony must be a bus account public key (A...)");
        }
        if config.colonies.keys().any(|key| !account_key(key)) {
            bail!("[server] colonies keys must be bus account public keys (A...)");
        }
        if config.colony.is_some() && !config.colonies.is_empty() {
            bail!("[server] names either colony or colonies, not both");
        }
        if config.nats.is_some() && config.colonies.len() > 1 {
            bail!(
                "[server] a bus connection is bound to one colony; configure separate listeners for multiple bus colonies"
            );
        }
        for path in [&mut config.tls_cert, &mut config.tls_key, &mut config.creds, &mut config.state_dir] {
            if let Some(value) = path.as_mut()
                && let Ok(rest) = value.strip_prefix("~")
            {
                *value = std::env::home_dir().context("no home directory")?.join(rest);
            }
        }
        if config
            .allowed_origins
            .iter()
            .any(|origin| origin == "*" || origin.ends_with('/') || origin.contains('?') || origin.contains('#'))
        {
            bail!("[server] allowed_origins names exact page origins, never * or a URL with a path, query or fragment");
        }
        let mut seen = HashSet::new();
        for origin in &config.allowed_origins {
            let (scheme, rest) =
                origin.split_once("://").context("[server] allowed_origins must be an http(s) origin")?;
            if !matches!(scheme, "http" | "https") || rest.is_empty() || rest.contains('/') || !seen.insert(origin) {
                bail!("[server] allowed_origins must be distinct http(s) origins without a path: {origin}");
            }
        }
        if config.tls_cert.is_some() != config.tls_key.is_some() {
            bail!("[server] tls_cert and tls_key must be set together");
        }
        config.listen.get_or_insert(SocketAddr::from(([127, 0, 0, 1], 8425)));
        if let Some(window) = &config.replay_window {
            parse_window(window)?;
        }
        if config.tls_cert.is_none() && !is_loopback(config.listen.context("missing listener")?) {
            bail!("[server] plain HTTP is allowed only on loopback; configure tls_cert and tls_key");
        }

        Ok(config)
    }

    pub fn tls(&self) -> Result<Option<TlsAcceptor>> {
        let (Some(cert), Some(key)) = (&self.tls_cert, &self.tls_key) else { return Ok(None) };
        use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject as _};
        let certs = CertificateDer::pem_file_iter(cert)
            .with_context(|| format!("reading {}", cert.display()))?
            .collect::<Result<Vec<_>, _>>()
            .with_context(|| format!("reading {}", cert.display()))?;
        let key = PrivateKeyDer::from_pem_file(key).with_context(|| format!("reading {}", key.display()))?;
        #[expect(deprecated, reason = "keep the explicit ring provider without a second TLS backend")]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let mut config = rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()?
            .with_no_client_auth()
            .with_single_cert(certs, key)?;
        config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        Ok(Some(TlsAcceptor::from(Arc::new(config))))
    }
}

pub(crate) fn parse_window(value: &str) -> Result<Duration> {
    let (number, unit) = value.split_at(value.find(|c: char| !c.is_ascii_digit()).unwrap_or(value.len()));
    let number = number.parse::<u64>().context("[server] replay_window must be a positive duration")?;
    if number == 0 {
        bail!("[server] replay_window must be positive");
    }
    let seconds = match unit {
        "s" => 1,
        "m" => 60,
        "h" => 3600,
        "d" => 86400,
        _ => bail!("[server] replay_window uses s, m, h or d"),
    };
    number.checked_mul(seconds).map(Duration::from_secs).context("[server] replay_window is too large")
}

pub(crate) fn account_key(key: &str) -> bool {
    nkeys::KeyPair::from_public_key(key).is_ok_and(|key| key.key_pair_type() == nkeys::KeyPairType::Account)
}

fn is_loopback(address: SocketAddr) -> bool {
    match address.ip() {
        IpAddr::V4(ip) => ip.is_loopback(),
        IpAddr::V6(ip) => ip.is_loopback(),
    }
}
