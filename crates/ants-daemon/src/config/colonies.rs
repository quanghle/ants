//! The colonies of the CLI's config file: the `[colonies.<name>]` profiles a person belonging to several colonies
//! keeps ([`Profiles`]), which of them is the default (`[cli]` `colony`), and the edits `ants colony` and
//! `ants login --colony` make to them in place ([`add`], [`use_colony`], [`remove`]), leaving the text around as it is,
//! comments included.

use std::path::{Path, PathBuf};

use ants_proto::JsDomain;
use anyhow::{Context as _, Result, bail};
use serde::Deserialize;
use toml_edit::{DocumentMut, Item, Table, value};

use super::cli::CliDefaults;
use super::{home_dir, resolve, write};

/// The longest colony name, in bytes.
pub const MAX_NAME: usize = 63;

/// One `[colonies.<name>]` table, as written.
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

/// What the CLI knows of one colony of the config file, its paths resolved.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Colony {
    /// The local name, which no JWT carries.
    pub name: String,
    pub nats: String,
    pub server: Option<String>,
    /// The credentials of the person in this colony.
    pub creds: PathBuf,
    pub js_domain: Option<JsDomain>,
    /// The origin of the colony's anthub, whose pull requests and merge queue `ants chat` shows; none without one.
    pub forge: Option<String>,
    /// Where `ants auth`, `ants signer` and `ants doctor` look for the colony's keys without `--dir`.
    pub auth_dir: Option<PathBuf>,
    /// The daemon config of this colony on this machine, which `ants doctor` reads without `--config`.
    pub config: Option<PathBuf>,
}

/// Every colony of a config file, and the one `[cli]` `colony` makes the default.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Profiles {
    pub default: Option<String>,
    pub colonies: std::collections::BTreeMap<String, Colony>,
}

impl Profiles {
    /// The colonies of the file at `path`; none when there is no file.
    pub fn load(path: &Path) -> Result<Self> {
        match std::fs::read_to_string(path) {
            Ok(text) => Self::parse(&text, &std::path::absolute(path)?, &home_dir()?),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(e) => Err(e).with_context(|| format!("reading config {}", path.display())),
        }
    }

    /// The colonies of `text`, the config file at `path` with `home` as the home directory `~` stands for. A name that
    /// is no colony name, a key a profile does not take or a profile without `nats` or `creds` is refused; whether
    /// `[cli]` `colony` names a defined colony is not checked here ([`Profiles::select`]).
    pub(super) fn parse(text: &str, path: &Path, home: &Path) -> Result<Self> {
        #[derive(Deserialize)]
        struct View {
            #[serde(default)]
            colonies: std::collections::BTreeMap<String, Section>,
            #[serde(default)]
            cli: Cli,
        }
        #[derive(Default, Deserialize)]
        struct Cli {
            colony: Option<String>,
        }
        let view: View = toml::from_str(text).with_context(|| format!("parsing config {}", path.display()))?;
        let base = path.parent().unwrap_or(Path::new("."));
        let mut colonies = std::collections::BTreeMap::new();
        for (name, section) in view.colonies {
            check_name(&name).with_context(|| format!("config {}: [colonies.{name}]", path.display()))?;
            check_forge(section.forge.as_deref())
                .with_context(|| format!("config {}: [colonies.{name}]", path.display()))?;
            if section.nats.is_none() && section.server.is_none() {
                bail!("config {}: [colonies.{name}] needs nats or server", path.display());
            }
            if let Some(server) = section.server.as_deref() {
                super::cli::check_http_server(server)?;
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
        Ok(Self { default: view.cli.colony, colonies })
    }

    /// The colony `explicit` names (`--colony`, `ANTS_COLONY`), else the default one; none when neither is named. Fails
    /// naming the colonies the file defines when the name is not one of them.
    pub fn select(&self, explicit: Option<&str>) -> Result<Option<&Colony>> {
        let (name, by) = match (explicit, &self.default) {
            (Some(name), _) => (name, "--colony"),
            (None, Some(name)) => (name.as_str(), "[cli] colony"),
            (None, None) => return Ok(None),
        };
        match self.colonies.get(name) {
            Some(colony) => Ok(Some(colony)),
            None => bail!("{by} names the colony {name:?}, which the config file does not define: {}", self.names()),
        }
    }

    /// The defined colonies, worded for a message.
    pub fn names(&self) -> String {
        if self.colonies.is_empty() {
            return "it defines none (`ants colony add` or `ants login --colony` adds one)".to_owned();
        }
        format!("it defines {}", self.colonies.keys().cloned().collect::<Vec<_>>().join(", "))
    }
}

/// Whether `forge`, if any, is the origin of a bus forge: `[cli]` `forge` and `[colonies.<name>]` `forge`.
pub(super) fn check_forge(forge: Option<&str>) -> Result<()> {
    match forge {
        Some(forge) if !ants_proto::forge::origin_ok(forge) => {
            bail!(
                "forge = {forge:?} is no origin of a forge: an http or https URL of a host, no path, no trailing slash"
            )
        }
        _ => Ok(()),
    }
}

/// Whether `name` is a colony name: `[a-z0-9][a-z0-9_-]*`, at most [`MAX_NAME`] bytes.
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

/// A colony to add to the file, by the keys of its table.
#[derive(Debug, Clone, Copy)]
pub struct New<'a> {
    pub name: &'a str,
    pub nats: &'a str,
    pub creds: &'a Path,
    pub js_domain: Option<&'a JsDomain>,
    pub auth_dir: Option<&'a Path>,
    pub config: Option<&'a Path>,
}

/// Whether adding a colony makes it the default one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Activate {
    /// Leave `[cli]` `colony` as it is.
    No,
    /// Set `[cli]` `colony` to the colony.
    Yes,
    /// Set it when `[cli]` names neither a colony nor credentials yet.
    IfUnset,
}

/// What [`add`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Added {
    /// Whether the colony was defined already, and only the keys given changed.
    pub updated: bool,
    /// Whether `[cli]` `colony` names it now.
    pub active: bool,
}

/// Define `colony` in the config file at `path`, creating the file when missing. A colony defined already is refused
/// unless `update`, which then sets only the keys `colony` gives. The file must load with the colony in place, or
/// nothing is written.
pub fn add(path: &Path, colony: &New<'_>, update: bool, activate: Activate) -> Result<Added> {
    check_name(colony.name)?;
    let mut added = Added { updated: false, active: false };
    rewrite(path, |doc| {
        let known = doc.get("colonies").and_then(Item::as_table_like).is_some_and(|t| t.contains_key(colony.name));
        if known && !update {
            bail!("the colony {} is defined already: `ants colony remove {}` first", colony.name, colony.name);
        }
        let empty = doc.as_table().is_empty();
        if !doc.contains_key("colonies") {
            let mut colonies = Table::new();
            colonies.set_implicit(true);
            doc.insert("colonies", Item::Table(colonies));
        }
        let colonies = table(doc, "colonies")?;
        if !known {
            let mut fresh = Table::new();
            if !empty {
                fresh.decor_mut().set_prefix("\n");
            }
            colonies.insert(colony.name, Item::Table(fresh));
        }
        let Some(keys) = colonies.get_mut(colony.name).and_then(Item::as_table_like_mut) else {
            bail!("[colonies.{}] is not a table", colony.name)
        };
        keys.insert("nats", value(colony.nats));
        keys.insert("creds", value(path_text(colony.creds)?));
        if let Some(js_domain) = colony.js_domain {
            keys.insert("js_domain", value(js_domain.as_str()));
        }
        if let Some(dir) = colony.auth_dir {
            keys.insert("auth_dir", value(path_text(dir)?));
        }
        if let Some(config) = colony.config {
            keys.insert("config", value(path_text(config)?));
        }
        added.updated = known;
        let unset = {
            let cli = doc.get("cli").and_then(Item::as_table_like);
            !cli.is_some_and(|cli| cli.contains_key("colony") || cli.contains_key("creds"))
        };
        if activate == Activate::Yes || (activate == Activate::IfUnset && unset) {
            table(doc, "cli")?.insert("colony", value(colony.name));
            added.active = true;
        } else {
            let active = doc.get("cli").and_then(Item::as_table_like).and_then(|cli| cli.get("colony"));
            added.active = active.and_then(Item::as_str) == Some(colony.name);
        }
        Ok(())
    })?;
    Ok(added)
}

/// Define or update an HTTP-only colony without inventing a NATS address.
pub fn add_http(path: &Path, colony: &New<'_>, server: &str, activate: Activate) -> Result<Added> {
    super::cli::check_http_server(server)?;
    check_name(colony.name)?;
    let mut added = Added { updated: false, active: false };
    rewrite(path, |doc| {
        let known = doc.get("colonies").and_then(Item::as_table_like).is_some_and(|t| t.contains_key(colony.name));
        let empty = doc.as_table().is_empty();
        if !doc.contains_key("colonies") {
            let mut colonies = Table::new();
            colonies.set_implicit(true);
            doc.insert("colonies", Item::Table(colonies));
        }
        let colonies = table(doc, "colonies")?;
        if !known {
            let mut fresh = Table::new();
            if !empty {
                fresh.decor_mut().set_prefix("\n");
            }
            colonies.insert(colony.name, Item::Table(fresh));
        }
        let keys = colonies.get_mut(colony.name).and_then(Item::as_table_like_mut).context("colony is not a table")?;
        keys.insert("creds", value(path_text(colony.creds)?));
        keys.insert("server", value(server));
        if let Some(domain) = colony.js_domain {
            keys.insert("js_domain", value(domain.as_str()));
        }
        let unset = !doc
            .get("cli")
            .and_then(Item::as_table_like)
            .is_some_and(|cli| cli.contains_key("colony") || cli.contains_key("creds"));
        if activate == Activate::Yes || (activate == Activate::IfUnset && unset) {
            table(doc, "cli")?.insert("colony", value(colony.name));
            added.active = true;
        }
        added.updated = known;
        Ok(())
    })?;
    Ok(added)
}

/// Make `name` the default colony in the config file at `path`: `[cli]` `colony`. Fails for a colony the file does not
/// define.
pub fn use_colony(path: &Path, name: &str) -> Result<()> {
    let profiles = Profiles::load(path)?;
    if !profiles.colonies.contains_key(name) {
        bail!("config {} does not define the colony {name:?}: {}", path.display(), profiles.names());
    }
    rewrite(path, |doc| {
        table(doc, "cli")?.insert("colony", value(name));
        Ok(())
    })
}

/// Remove the colony `name` from the config file at `path`, and `[cli]` `colony` when it names it. Returns whether it
/// was the default colony. The credentials files stay. Fails for a colony the file does not define.
pub fn remove(path: &Path, name: &str) -> Result<bool> {
    let profiles = Profiles::load(path)?;
    if !profiles.colonies.contains_key(name) {
        bail!("config {} does not define the colony {name:?}: {}", path.display(), profiles.names());
    }
    let mut was_default = false;
    rewrite(path, |doc| {
        let colonies = table(doc, "colonies")?;
        colonies.remove(name);
        let none_left = colonies.is_empty();
        if none_left {
            doc.remove("colonies");
        }
        if let Some(cli) = doc.get_mut("cli").and_then(Item::as_table_like_mut)
            && cli.get("colony").and_then(Item::as_str) == Some(name)
        {
            cli.remove("colony");
            was_default = true;
        }
        let bare = |item: &Item| {
            let commented =
                |text: Option<&toml_edit::RawString>| text.is_some_and(|t| t.as_str().is_none_or(|t| t.contains('#')));
            item.as_table().is_some_and(|cli| {
                cli.is_empty() && !commented(cli.decor().prefix()) && !commented(cli.decor().suffix())
            })
        };
        if doc.get("cli").is_some_and(bare) {
            doc.remove("cli");
        }
        Ok(())
    })?;
    Ok(was_default)
}

/// The table `key` of `doc`, created when missing.
fn table<'a>(doc: &'a mut DocumentMut, key: &str) -> Result<&'a mut dyn toml_edit::TableLike> {
    doc.entry(key)
        .or_insert_with(|| Item::Table(Table::new()))
        .as_table_like_mut()
        .with_context(|| format!("[{key}] is not a table"))
}

fn path_text(path: &Path) -> Result<&str> {
    path.to_str().with_context(|| format!("{} is not UTF-8", path.display()))
}

/// Read the config file at `path` (empty when missing), let `change` edit it, check that it loads, then write it.
fn rewrite(path: &Path, change: impl FnOnce(&mut DocumentMut) -> Result<()>) -> Result<()> {
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(e) => return Err(e).with_context(|| format!("reading config {}", path.display())),
    };
    let new = edited(&text, &std::path::absolute(path)?, &home_dir()?, change)?;
    if let Some(dir) = path.parent().filter(|dir| !dir.as_os_str().is_empty()) {
        std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    }
    write(path, &new)
}

/// `text` as `change` edits it, which must load as the config file at `path`.
pub(super) fn edited(
    text: &str,
    path: &Path,
    home: &Path,
    change: impl FnOnce(&mut DocumentMut) -> Result<()>,
) -> Result<String> {
    let mut doc: DocumentMut = text.parse().with_context(|| format!("parsing config {}", path.display()))?;
    change(&mut doc)?;
    let new = doc.to_string();
    CliDefaults::parse(&new, path, home).context("the config file would not load with the change")?;
    Ok(new)
}
