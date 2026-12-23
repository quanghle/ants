//! The CLI profile selection and credential/forge paths, without daemon configuration.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use ants_proto::JsDomain;
use anyhow::{Context as _, Result, bail};
use serde::Deserialize;

use crate::resolve;

/// The longest colony name, in bytes.
pub const MAX_NAME: usize = 63;

/// One resolved CLI colony.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Colony {
    /// The local name, which no JWT carries.
    pub name: String,
    pub nats: String,
    pub server: Option<String>,
    pub creds: PathBuf,
    pub js_domain: Option<JsDomain>,
    pub forge: Option<String>,
    pub auth_dir: Option<PathBuf>,
    pub config: Option<PathBuf>,
}

/// The CLI defaults that select a credentials file, and the named profiles.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Profiles {
    pub default: Option<String>,
    pub colonies: BTreeMap<String, Colony>,
    pub creds: Option<PathBuf>,
    pub forge: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Section {
    nats: Option<String>,
    server: Option<String>,
    creds: PathBuf,
    js_domain: Option<JsDomain>,
    forge: Option<String>,
    auth_dir: Option<PathBuf>,
    config: Option<PathBuf>,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cli {
    colony: Option<String>,
    creds: Option<PathBuf>,
    forge: Option<String>,
    #[serde(rename = "nats")]
    _nats: Option<serde::de::IgnoredAny>,
    #[serde(rename = "server")]
    _server: Option<serde::de::IgnoredAny>,
    #[serde(rename = "js_domain")]
    _js_domain: Option<serde::de::IgnoredAny>,
    #[serde(rename = "human")]
    _human: Option<serde::de::IgnoredAny>,
    #[serde(rename = "auto_archive")]
    _auto_archive: Option<serde::de::IgnoredAny>,
    #[serde(rename = "summaries")]
    _summaries: Option<serde::de::IgnoredAny>,
    #[serde(rename = "summary_ant")]
    _summary_ant: Option<serde::de::IgnoredAny>,
    #[serde(rename = "summary_daily_tokens")]
    _summary_daily_tokens: Option<serde::de::IgnoredAny>,
    #[serde(rename = "inline_images")]
    _inline_images: Option<serde::de::IgnoredAny>,
    #[serde(rename = "theme")]
    _theme: Option<serde::de::IgnoredAny>,
    #[serde(rename = "animate")]
    _animate: Option<serde::de::IgnoredAny>,
    #[serde(rename = "mouse")]
    _mouse: Option<serde::de::IgnoredAny>,
    #[serde(rename = "notify")]
    _notify: Option<serde::de::IgnoredAny>,
}

impl Profiles {
    /// Parse the selected fields of a config; validate all declared profiles.
    pub fn parse(text: &str, path: &Path, home: &Path) -> Result<Self> {
        #[derive(Deserialize)]
        struct View {
            #[serde(default)]
            colonies: BTreeMap<String, Section>,
            #[serde(default)]
            cli: Cli,
        }
        let view: View = toml::from_str(text).with_context(|| format!("parsing config {}", path.display()))?;
        let base = path.parent().unwrap_or(Path::new("."));
        let mut colonies = BTreeMap::new();
        for (name, section) in view.colonies {
            check_name(&name).with_context(|| format!("config {}: [colonies.{name}]", path.display()))?;
            check_forge(section.forge.as_deref())
                .with_context(|| format!("config {}: [colonies.{name}]", path.display()))?;
            if section.nats.is_none() && section.server.is_none() {
                bail!("config {}: [colonies.{name}] needs nats or server", path.display());
            }
            if let Some(server) = section.server.as_deref() {
                check_http_server(server)?;
            }
            let colony = Colony {
                nats: section.nats.unwrap_or_default(),
                server: section.server,
                creds: resolve(&section.creds, base, home),
                js_domain: section.js_domain,
                forge: section.forge,
                auth_dir: section.auth_dir.map(|dir| resolve(&dir, base, home)),
                config: section.config.map(|config| resolve(&config, base, home)),
                name: name.clone(),
            };
            colonies.insert(name, colony);
        }
        check_forge(view.cli.forge.as_deref()).with_context(|| format!("config {}: [cli]", path.display()))?;
        Ok(Self {
            default: view.cli.colony,
            colonies,
            creds: view.cli.creds.map(|creds| resolve(&creds, base, home)),
            forge: view.cli.forge,
        })
    }

    /// The explicit profile, else the default, else no profile; unknown names are errors.
    pub fn select(&self, explicit: Option<&str>) -> Result<Option<&Colony>> {
        let (name, by) = match (explicit, &self.default) {
            (Some(name), _) => (name, "--colony"),
            (None, Some(name)) => (name.as_str(), "[cli] colony"),
            (None, None) => return Ok(None),
        };
        self.colonies.get(name).map(Some).ok_or_else(|| {
            anyhow::anyhow!("{by} names the colony {name:?}, which the config file does not define: {}", self.names())
        })
    }

    /// The defined colonies for an error message.
    pub fn names(&self) -> String {
        if self.colonies.is_empty() {
            return "it defines none (`ants colony add` or `ants login --colony` adds one)".to_owned();
        }
        format!("it defines {}", self.colonies.keys().cloned().collect::<Vec<_>>().join(", "))
    }
}

/// Check a local colony name.
pub fn check_name(name: &str) -> Result<()> {
    let mut bytes = name.bytes();
    let first_ok = bytes.next().is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit());
    let rest_ok = bytes.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-');
    if !first_ok || !rest_ok || name.len() > MAX_NAME {
        bail!(
            "{name:?} is not a colony name: lowercase letters, digits, - and _, starting with a letter or digit, at most {MAX_NAME} bytes"
        );
    }
    Ok(())
}

/// Check the configured forge, when present.
pub fn check_forge(forge: Option<&str>) -> Result<()> {
    if let Some(forge) = forge
        && !ants_proto::forge::origin_ok(forge)
    {
        bail!("forge = {forge:?} is no origin of a forge: an http or https URL of a host, no path, no trailing slash");
    }
    Ok(())
}

/// Check an HTTP service address.
pub fn check_http_server(url: &str) -> Result<()> {
    let parsed = url::Url::parse(url)?;
    if !matches!(parsed.scheme(), "http" | "https")
        || parsed.host_str().is_none()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        bail!("server = {url:?} is not an HTTP(S) service URL");
    }
    Ok(())
}
