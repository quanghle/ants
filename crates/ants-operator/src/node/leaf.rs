//! `ants-node leaf config`: the nats-server configuration of a machine's leaf node.
//!
//! Every ants process on a machine connects to its leaf node on localhost; the leaf alone reaches the hub, through one
//! uplink: the hub's leafnode port over TCP (`nats-leaf://`, `tls://`, also through `devtunnel connect`) or its
//! websocket listener (`ws://`, `wss://`, also behind a reverse proxy). Switching the uplink rewrites this file and
//! reloads the leaf, through its service when one runs the file ([`take`]); nothing else on the machine changes.
//!
//! Clients reach the hub's JetStream through the hub's domain. The leaf runs a JetStream of its own, in a domain named
//! after the machine, only to keep the machine's outbox (`ants-node leaf outbox`) while the uplink is down; the hub sources
//! it from there. It trusts the bus's operator through the same `server.conf` as the hub, so it checks local clients
//! against their own credentials, and its uplink carries the credentials of `ants-server auth leaf`.
//!
//! JetStream lives in the team's store account, on the leaf as on the hub, so a second uplink, to the same hub URLs,
//! joins the leaf's store account to the hub's with the store account credentials `ants-server auth leaf` writes beside the
//! uplink's: it carries only the hub's sourcing of the outbox, in the machine's domain, so a client's request to the
//! hub's domain takes the first uplink alone.
//!
//! A third uplink joins the leaf's system account to the hub's with the system account
//! credentials `ants-server auth leaf` writes beside the uplink's: allowed only to hear updates of the bus's account and
//! answer them, it brings the leaf every account `ants-server auth push` sends the hub, revocations included. The leaf keeps
//! accounts in a `full` resolver of its own, so the last one pushed outlives restarts with an older `server.conf`.
//! That resolver also asks the hub's, if the hub runs a `full` one, for its accounts every [`RESOLVER_SYNC`], so a leaf
//! offline during a push catches up once it reconnects.
//!
//! A colony on a shared cluster ([`Leaf::shared`]) has no system account of the hub's to join, so its leaf node has
//! two uplinks, the bus's and the store's, and trusts the leaf-server.conf `ants-server auth leaf` writes in place of the
//! hub's `server.conf`: an operator and system account of its own that sign the colony's two accounts, revocations
//! included, kept in the memory resolver of that file. A revocation reaches the leaf node by copying the new file
//! there and reloading it ([`SHARED_REVOCATION`]).

use std::fmt::Write as _;
use std::fs;
use std::net::SocketAddr;
use std::path::{Component, Path, PathBuf};

use ants_daemon::config::Summary;
use ants_proto::{JsDomain, Machine};
use anyhow::{Context as _, Result, bail};
use data_encoding::BASE64URL_NOPAD;
use serde_json::Value;

use crate::node::conf::{entries, quote, uncommented, value};
use crate::service::{Action, Outcome, Service, failure, manual_active};

pub(crate) mod uplink;

/// Where every ants process connects by default.
pub const DEFAULT_LISTEN: &str = "127.0.0.1:4222";
/// nats-server's own default for a remote without a port; written out so the file says where it goes.
const LEAFNODE_PORT: u16 = 7422;

/// How often the leaf's resolver asks the hub's for accounts newer than its own: at most that long after reconnecting,
/// a leaf applies the pushes it missed. The hub answers with nothing while their accounts match, so this costs little.
const RESOLVER_SYNC: &str = "10s";

/// How a leaf node of a shared cluster takes a revocation: its clients are checked against the accounts of its
/// `leaf-server.conf`, which a reload (SIGHUP) reads again, closing the revoked client's connection and no other.
pub const SHARED_REVOCATION: &str =
    "copy the new leaf-server.conf to the leaf node's machine and reload the leaf node (SIGHUP)";

/// The line of a leaf node configuration of a colony on a shared cluster ([`Leaf::shared`]) saying so.
const SHARED_MARKER: &str = "# A colony on a shared cluster: no uplink to the hub's system account.";

/// Whether the leaf node configuration `text`, as [`write()`] writes it, is of a colony on a shared cluster.
pub fn is_shared(text: &str) -> bool {
    text.lines().any(|line| line == SHARED_MARKER)
}

/// The leaf inspected by the selected colony's daemon, or the machine default without a colony config.
pub(crate) fn active_path() -> Result<PathBuf> {
    match crate::defaults::active().and_then(|active| active.config.as_deref()) {
        Some(config) => {
            let summary = Summary::load_required(config)?;
            let path = summary.leaf_config.clone();
            implicit_path(summary)?.with_context(|| {
                format!(
                    "{} manages {}, which has no recognized leaf uplink: give --out or --leaf-config explicitly",
                    config.display(),
                    path.display()
                )
            })
        }
        None => default_path(),
    }
}

/// A candidate from the daemon config. An existing managed server must have a recognized uplink to count as a leaf.
pub(crate) fn implicit_path(summary: Summary) -> Result<Option<PathBuf>> {
    let path = summary.leaf_config;
    if summary.leaf_config_from_managed {
        match fs::read_to_string(&path) {
            Ok(text) => {
                let text = uncommented(&text);
                if !entries(&text).iter().any(|(key, _)| *key == "leafnodes") || parse_uplink(&text, &path).is_err() {
                    return Ok(None);
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e).with_context(|| format!("reading {}", path.display())),
        }
    }
    Ok(Some(path))
}

/// The machine default, `~/.config/ants/leaf.conf`.
pub fn default_path() -> Result<PathBuf> {
    Ok(crate::auth::default_dir()?.with_file_name("leaf.conf"))
}

/// A machine's leaf node.
pub struct Leaf<'a> {
    /// Machine name, the leaf's `server_name` and JetStream domain.
    pub machine: &'a Machine,
    /// The hub's JetStream domain, which the machine's must differ from.
    pub hub_domain: Option<&'a JsDomain>,
    /// Hub URLs of the one remote, all of one scheme.
    pub uplinks: &'a [String],
    /// Uplink credentials from `ants-server auth leaf`.
    pub creds: &'a Path,
    /// System account credentials from `ants-server auth leaf`, for the third uplink bringing the hub's account updates;
    /// defaults to `leaf-<machine>.system.creds` beside [`Leaf::creds`] when `None`. Not used when [`Leaf::shared`].
    pub system_creds: Option<&'a Path>,
    /// A colony on a shared cluster: no third uplink to the hub's system account, which the colony cannot reach, and
    /// [`Leaf::server_conf`] is the colony's own leaf-server.conf.
    pub shared: bool,
    /// The team's `server.conf` from `ants-server auth init`, or, when [`Leaf::shared`], the `leaf-server.conf` of
    /// `ants-server auth leaf`.
    pub server_conf: &'a Path,
    /// CA of a hub certificate the platform does not trust (`tls://` and `wss://` only).
    pub ca_file: Option<&'a Path>,
    /// HTTP CONNECT forward proxy in front of the uplink.
    pub proxy: Option<&'a str>,
    /// Local client address: loopback only.
    pub listen: &'a str,
}

/// The file [`write()`] keeps in the store account's directory of the leaf node's JetStream store ([`store_seed`]).
/// nats-server registers the accounts it finds a directory of there as JetStream starts, before the uplinks; without
/// one, on a first start, the team and store accounts' uplinks both load the store account at once, and nats-server
/// (2.15.3 and 2.15.4 alike) may leave the team account without some of its imports from it, the outbox's among
/// them, until the leaf node restarts. nats-server removes an empty account directory as it starts, hence the file.
const STORE_SEED: &str = "ants-store-account";

/// Write the leaf node configuration of `leaf` to `out`, replacing any earlier one, and the store account's directory
/// in its JetStream store ([`STORE_SEED`]).
pub fn write(leaf: &Leaf, out: &Path) -> Result<()> {
    let out = normalize(out)?;
    let dir = out.parent().context("no directory for the leaf configuration")?;
    fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let text = render(leaf, dir)?;
    fs::write(&out, text).with_context(|| format!("writing {}", out.display()))?;
    let seed = store_seed(&out)?;
    let account = seed.parent().context("no directory for the store account")?;
    fs::create_dir_all(account).with_context(|| format!("creating {}", account.display()))?;
    fs::write(&seed, "Has the leaf node load the store account before its uplinks (`ants-node leaf config`).\n")
        .with_context(|| format!("writing {}", seed.display()))
}

/// Where [`write()`] keeps [`STORE_SEED`] for the leaf node configuration at `path`: in the directory of the store
/// account, the one whose remote uses the store account credentials, under the `jetstream` directory nats-server puts
/// in its `store_dir`.
pub fn store_seed(path: &Path) -> Result<PathBuf> {
    let text = fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    let store_dir = value(&text, path, "store_dir")?;
    let store_creds = crate::auth::leaf_store_creds(&PathBuf::from(value(&text, path, "credentials")?));
    let account = store_account(&text, &store_creds)
        .with_context(|| format!("{}: no remote with {}", path.display(), store_creds.display()))?;
    Ok(Path::new(&store_dir).join("jetstream").join(account).join(STORE_SEED))
}

/// The account of the remote of the leaf node configuration `text`, as [`write()`] writes it, that connects with the
/// credentials file `creds`.
fn store_account(text: &str, creds: &Path) -> Option<String> {
    let creds = normalize(creds).ok()?;
    let quoted = |line: &str, key: &str| {
        let value = line.trim().strip_prefix(key)?.trim_start().strip_prefix(':')?;
        serde_json::from_str::<String>(value.trim()).ok()
    };
    let mut account = None;
    for line in text.lines() {
        if let Some(named) = quoted(line, "account") {
            account = Some(named);
        } else if let Some(named) = quoted(line, "credentials")
            && normalize(Path::new(&named)).is_ok_and(|named| named == creds)
        {
            return account;
        }
    }
    None
}

/// The machine name and uplink credentials of the leaf node configuration at `path`, as [`write()`] writes it.
pub fn read_uplink(path: &Path) -> Result<(Machine, PathBuf)> {
    let text = fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    parse_uplink(&text, path)
}

fn parse_uplink(text: &str, path: &Path) -> Result<(Machine, PathBuf)> {
    let machine =
        value(text, path, "server_name")?.parse().with_context(|| format!("{}: server_name", path.display()))?;
    Ok((machine, PathBuf::from(value(text, path, "credentials")?)))
}

/// The address the leaf node of the configuration at `path`, as [`write()`] writes it, listens on for local clients.
pub fn read_listen(path: &Path) -> Result<String> {
    let text = fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    value(&text, path, "listen")
}

/// The credentials paths of the remotes of the leaf node configuration `text`, as written.
fn credentials_paths(text: &str) -> Vec<String> {
    text.lines()
        .filter_map(|line| line.trim().strip_prefix("credentials")?.trim_start().strip_prefix(':'))
        .filter_map(|value| serde_json::from_str::<String>(value.trim()).ok())
        .collect()
}

/// Whether a remote of the leaf node configuration `text`, as [`write()`] writes it, connects with the credentials
/// file `creds`, however either spells its path ([`normalize`]): [`reconnect_uplink`] respells the uplink's.
pub fn uses_credentials(text: &str, creds: &Path) -> bool {
    let Ok(creds) = normalize(creds) else { return false };
    credentials_paths(text).into_iter().any(|named| normalize(Path::new(&named)).is_ok_and(|named| named == creds))
}

/// How a running leaf node takes the configuration `new` in place of `old`, both as [`write()`] writes them. A reload
/// (SIGHUP) adds and drops remotes, a remote being its URLs, account and credentials, and changes their TLS settings;
/// nats-server refuses it for any other change, the proxy of a kept remote included, which needs a restart, as does a
/// first configuration.
pub fn switch(old: Option<&str>, new: &str) -> Action {
    /// The lines naming a remote, and its proxy.
    type Remote<'a> = (Vec<&'a str>, Option<&'a str>);
    /// The settings outside `leafnodes`, and the remotes, comments left out.
    fn parse(text: &str) -> (Vec<&str>, Vec<Remote<'_>>) {
        let mut lines = text.lines().map(str::trim).filter(|l| !l.is_empty() && !l.starts_with('#'));
        let head = lines.by_ref().take_while(|l| *l != "leafnodes {").collect();
        let mut remotes = Vec::new();
        for line in lines {
            match line {
                "{" => remotes.push((Vec::new(), None)),
                l if l.starts_with("proxy") => {
                    if let Some(remote) = remotes.last_mut() {
                        remote.1 = Some(l);
                    }
                }
                l if ["urls:", "account:", "credentials:"].iter().any(|key| l.starts_with(key)) => {
                    if let Some(remote) = remotes.last_mut() {
                        remote.0.push(l);
                    }
                }
                _ => {}
            }
        }
        (head, remotes)
    }
    let Some(old) = old else { return Action::Restart };
    let ((old_head, old_remotes), (new_head, new_remotes)) = (parse(old), parse(new));
    let proxy_changed = old_remotes
        .iter()
        .any(|(id, proxy)| new_remotes.iter().any(|(new_id, new_proxy)| id == new_id && proxy != new_proxy));
    if old_head == new_head && !proxy_changed { Action::Reload } else { Action::Restart }
}

/// Has the leaf node of `out` take the configuration `new` just written there in place of `old` ([`switch`]), with
/// `apply` doing it on its service ([`crate::service::Services::apply`]), and says what came of it or how to do it by
/// hand.
///
/// A reload keeps the connection of a remote left as it was, on the user it connected as, though `ants-server auth leaf` may
/// have reissued its credentials in place since: so each remote whose credentials path `old` names as it is takes
/// another spelling of it first ([`reconnect_reissued`]), and connects again with the credentials its file holds now.
pub fn take(out: &Path, old: Option<&str>, new: &str, apply: impl FnOnce(Action) -> Outcome) -> String {
    let action = switch(old, new);
    let kept: Vec<String> = old.map_or_default(credentials_paths);
    let respelled = match action {
        Action::Reload if !kept.is_empty() => respell_credentials(out, |_, named| kept.iter().any(|k| k == named)),
        _ => Ok(0),
    };
    let out = out.display();
    match (apply(action), action) {
        (Outcome::Done(command), Action::Reload) => match respelled {
            Ok(0) => format!("leaf node reloaded to take the uplinks of {out} ({command})"),
            Ok(_) => format!(
                "leaf node reloaded to take the uplinks of {out}, each connecting again with the credentials its file \
                 holds now ({command})"
            ),
            Err(e) => format!(
                "leaf node reloaded to take the uplinks of {out} ({command}); {e:#}: {}",
                restart_for_reissued("")
            ),
        },
        (Outcome::Done(command), _) if old.is_none() => format!("leaf node restarted to read {out} ({command})"),
        (Outcome::Done(command), _) => {
            format!("leaf node restarted, as a reload takes uplink changes only ({command})")
        }
        (Outcome::NotRunning, _) => format!("the leaf node service is not running; it reads {out} once started"),
        (outcome, _) if old.is_none() => {
            format!(
                "{}start: nats-server -c {out} (scripts/install-units.sh installs it as a service)",
                failure(outcome)
            )
        }
        (outcome, Action::Reload) => format!(
            "{}switch the uplink: send the running leaf node SIGHUP (`nats-server --signal reload`), or reload its \
             service ({})",
            failure(outcome),
            manual_active(Service::Nats, Action::Reload)
        ),
        (outcome, _) => format!(
            "{}restart the running leaf node, as a reload takes uplink changes only (stop it and run \
             `nats-server -c {out}`), or restart its service ({})",
            failure(outcome),
            manual_active(Service::Nats, Action::Restart)
        ),
    }
}

/// Have the leaf node of the configuration at `path`, as [`write()`] writes it, connect its uplink again, to send the
/// uplink credentials just renewed in their file. nats-server reads that file at each connect, but a reload keeps the
/// connection of an unchanged remote, and a restart would cut every local connection too. So the remote's credentials
/// path takes another spelling of the same file ([`respell`]): a remote being its URLs, account and credentials path, the
/// reload drops it and adds it again, which reconnects the uplink alone.
/// `apply` reloads the leaf node's service ([`crate::service::Services::apply`]);
/// returns what came of it, or how to do it by hand.
pub fn reconnect_uplink(path: &Path, apply: impl FnOnce(Action) -> Outcome) -> Result<String> {
    if respell_credentials(path, |at, _| at == 0)? == 0 {
        bail!("{}: no credentials (written by `ants-node leaf config`?)", path.display());
    }
    Ok(match apply(Action::Reload) {
        Outcome::Done(command) => {
            format!("the leaf node reloaded to connect its uplink again with the renewed credentials ({command})")
        }
        Outcome::NotRunning => {
            "the leaf node service is not running; it connects with the renewed uplink credentials once started"
                .to_owned()
        }
        outcome => format!(
            "{}send the running leaf node SIGHUP (`nats-server --signal reload`), or reload its service ({}), to \
             connect its uplink again with the renewed credentials ({} names them anew for that); local connections \
             stay up",
            failure(outcome),
            manual_active(Service::Nats, Action::Reload),
            path.display()
        ),
    })
}

/// Have the leaf node of the configuration at `path`, as [`write()`] writes it, connect again each uplink whose
/// credentials file is one of `reissued`, to send the credentials `ants-server auth leaf` just reissued in place: a reload of
/// an unchanged configuration keeps the uplinks on the users they connected as, so each such remote's credentials
/// path takes another spelling of the same file, as in [`reconnect_uplink`]. Errs when the configuration does not read
/// or no remote uses any of `reissued`. `apply` reloads the leaf node's service; returns what came of it, or how to do
/// it by hand.
pub fn reconnect_reissued(path: &Path, reissued: &[PathBuf], apply: impl FnOnce(Action) -> Outcome) -> Result<String> {
    let reissued: Vec<PathBuf> = reissued.iter().filter_map(|creds| normalize(creds).ok()).collect();
    let count =
        respell_credentials(path, |_, named| normalize(Path::new(named)).is_ok_and(|named| reissued.contains(&named)))?;
    if count == 0 {
        bail!("{}: no uplink uses the reissued credentials", path.display());
    }
    let uplinks = if count == 1 { "uplink" } else { "uplinks" };
    Ok(match apply(Action::Reload) {
        Outcome::Done(command) => {
            format!(
                "the leaf node reloaded to connect its {count} {uplinks} again with the reissued credentials ({command})"
            )
        }
        Outcome::NotRunning => {
            "the leaf node service is not running; it connects with the reissued uplink credentials once started"
                .to_owned()
        }
        outcome => format!(
            "{}{}",
            failure(outcome),
            restart_for_reissued(&format!(
                "or send it SIGHUP (`nats-server --signal reload`), as {} names them anew for that",
                path.display()
            ))
        ),
    })
}

/// What to do by hand for a leaf node to take uplink credentials reissued in place, `or` adding another way.
pub fn restart_for_reissued(or: &str) -> String {
    let or = if or.is_empty() { String::new() } else { format!(", {or}") };
    format!(
        "restart the leaf node's nats-server for the reissued uplink credentials to take effect ({}){or}: a plain \
         reload keeps its uplinks connected as the users of the credentials before",
        manual_active(Service::Nats, Action::Restart)
    )
}

/// Respell, in the configuration at `path`, the credentials path of each remote for which `respelled` holds, given
/// its place among the remotes and its path as written ([`respell`]); writes the file, unless none, and returns how
/// many it respelled.
fn respell_credentials(path: &Path, respelled: impl Fn(usize, &str) -> bool) -> Result<usize> {
    let text = fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    let (mut at, mut count) = (0, 0);
    let mut new = String::with_capacity(text.len() + 8);
    for line in text.split_inclusive('\n') {
        let key = line.trim_start();
        let named = key
            .strip_prefix("credentials")
            .and_then(|rest| rest.trim_start().strip_prefix(':'))
            .and_then(|value| serde_json::from_str::<String>(value.trim()).ok());
        match named {
            Some(named) => {
                if respelled(at, &named) {
                    let indent = &line[..line.len() - key.len()];
                    let end = if line.ends_with('\n') { "\n" } else { "" };
                    let _ = write!(new, "{indent}credentials: {}{end}", quote(&respell(&named)));
                    count += 1;
                } else {
                    new.push_str(line);
                }
                at += 1;
            }
            None => new.push_str(line),
        }
    }
    if count == 0 {
        return Ok(0);
    }
    // At once, as nats-server may be reading it for an earlier reload.
    ants_daemon::config::write(path, &new)?;
    Ok(count)
}

/// [`reconnect_uplink`], saying instead how to restart the leaf node by hand when the configuration at `path` cannot
/// be respelled.
pub fn use_renewed_uplink(path: &Path, apply: impl FnOnce(Action) -> Outcome) -> String {
    reconnect_uplink(path, apply).unwrap_or_else(|e| {
        format!(
            "{e:#}; restart the leaf node to use the renewed uplink credentials ({})",
            manual_active(Service::Nats, Action::Restart)
        )
    })
}

/// How many spellings [`respell`] goes through: nats-server takes the path for unchanged only when it comes around
/// between two of its reads of the configuration.
const SPELLINGS: usize = 8;

/// The next spelling of the file `path`: with one more `./` before its name (`.\` after a Windows directory), or with
/// none after the last.
fn respell(path: &str) -> String {
    respell_at(path, std::path::is_separator)
}

/// [`respell`], with the separators of paths of the platform whose separators `is_separator` tells.
fn respell_at(path: &str, is_separator: impl Fn(char) -> bool) -> String {
    let (mut dir, name) = path.split_at(path.rfind(&is_separator).map_or(0, |at| at + 1));
    let separator = dir.chars().next_back().unwrap_or('/');
    let mut dots = 0;
    while let Some(parent) = dir.strip_suffix(&is_separator).and_then(|dir| dir.strip_suffix('.'))
        && (parent.is_empty() || parent.ends_with(&is_separator))
    {
        dir = parent;
        dots += 1;
    }
    format!("{dir}{}{name}", format!(".{separator}").repeat((dots + 1) % SPELLINGS))
}

/// The configuration of `leaf`, for a file in `dir`.
fn render(leaf: &Leaf, dir: &Path) -> Result<String> {
    let dir = normalize(dir)?;
    if leaf.hub_domain.is_some_and(|hub| hub.as_str() == leaf.machine.as_str()) {
        bail!("machine {} would take the hub's JetStream domain; name it otherwise", leaf.machine);
    }
    let listen: SocketAddr = leaf
        .listen
        .parse()
        .with_context(|| format!("--listen {}: expected an address such as {DEFAULT_LISTEN}", leaf.listen))?;
    if !listen.ip().is_loopback() {
        bail!("--listen {listen}: the leaf node serves this machine only; use a loopback address");
    }
    let uplinks = leaf.uplinks.iter().map(|u| Uplink::parse(u)).collect::<Result<Vec<_>>>()?;
    let Some(first) = uplinks.first() else { bail!("no uplink given") };
    if let Some(other) = uplinks.iter().find(|u| u.scheme != first.scheme) {
        bail!("uplinks {} and {} differ in scheme; give one scheme for all", first.url(), other.url());
    }
    let secure = matches!(first.scheme, Scheme::Tls | Scheme::Wss);
    if leaf.ca_file.is_some() && !secure {
        bail!("--ca-file needs a tls:// or wss:// uplink");
    }
    if let Some(proxy) = leaf.proxy {
        check_proxy(proxy)?;
    }

    let accounts = Accounts::read(leaf, first.scheme)?;
    // nats-server joins an include to the including file's directory, even an absolute one.
    let include = relative(&dir, &accounts.server_conf)?;

    let remotes = remotes(leaf, &uplinks, secure, &accounts)?;
    let resolver = match accounts.system {
        Some(_) => format!(
            "# Keeps the bus's account as last pushed (`ants-server auth push`, through the hub and the system account's uplink)\n\
             # across restarts and reloads, even with an older server.conf, and every {RESOLVER_SYNC} asks a hub with a full\n\
             # resolver for a newer one, missed while the uplink was down.\n\
             resolver {{ type: full, dir: {jwt}, interval: {sync} }}\n",
            jwt = quote(&dir.join("jwt").to_string_lossy()),
            sync = quote(RESOLVER_SYNC),
        ),
        None => format!(
            "{SHARED_MARKER}\n\
             # The colony's accounts and their revocations are those of the leaf-server.conf above: the hub sends a\n\
             # leaf node no account updates.\n"
        ),
    };
    Ok(format!(
        "# Written by `ants-node leaf config {machine}`: the leaf node every ants process on {machine} connects to, and its\n\
         # uplink to the hub. To switch the uplink, run `ants-node leaf config` again: it reloads the leaf (SIGHUP).\n\
         server_name: {name}\n\
         listen: {listen}\n\
         # Notices a dead uplink in about a minute, and keeps proxies with idle timeouts from dropping it.\n\
         ping_interval: \"20s\"\n\
         include {include}\n\
         {resolver}\
         # Only for the outbox, which keeps what the hub could not take while the uplink was down; clients reach the\n\
         # hub's JetStream through its domain.\n\
         jetstream {{\n  domain: {name}\n  store_dir: {store}\n  max_memory_store: 64MB\n  max_file_store: 1GB\n}}\n\
         feature_flags {{ js_ack_fc_v2: true }}\n\
         leafnodes {{\n  remotes: [\n{remotes}  ]\n}}\n",
        machine = leaf.machine,
        name = quote(leaf.machine.as_str()),
        listen = quote(&listen.to_string()),
        include = quote(&include.to_string_lossy()),
        store = quote(&dir.join("jetstream").to_string_lossy()),
    ))
}

/// The credentials of a leaf's uplinks and the accounts they are for, checked against the bus's server.conf.
struct Accounts {
    creds: PathBuf,
    account: String,
    /// The store account's credentials and the account, for the second uplink.
    store: (PathBuf, String),
    server_conf: PathBuf,
    /// The system account's credentials and the account, for the third uplink; none for a colony on a shared cluster.
    system: Option<(PathBuf, String)>,
}

impl Accounts {
    /// The credentials `leaf` names for uplinks of `scheme`, each checked to be for an account the bus's server.conf
    /// trusts, the system account's for the system account.
    fn read(leaf: &Leaf, scheme: Scheme) -> Result<Self> {
        let creds = existing(leaf.creds, "uplink credentials (`ants-server auth leaf` writes them)")?;
        let account = leaf_account(&creds, scheme)?;
        let what = if leaf.shared {
            "leaf-server.conf (`ants-server auth leaf` writes it; copy it from the auth directory)"
        } else {
            "server.conf (copy it from the auth directory)"
        };
        let server_conf = existing(leaf.server_conf, what)?;
        let trust = fs::read_to_string(&server_conf).with_context(|| format!("reading {}", server_conf.display()))?;
        if leaf.shared && !crate::auth::is_leaf_server_conf(&trust) {
            bail!(
                "{} is not the leaf-server.conf of a colony on a shared cluster (`ants-server auth leaf` writes it)",
                server_conf.display()
            );
        }
        if !leaf.shared && crate::auth::is_leaf_server_conf(&trust) {
            bail!("{} is the trust file of a leaf node on a shared cluster: give --no-system", server_conf.display());
        }
        if !trust.contains(&account) {
            bail!(
                "{} does not trust the account of {}; use the bus's server.conf",
                server_conf.display(),
                creds.display()
            );
        }
        let store = existing(
            &crate::auth::leaf_store_creds(&creds),
            "store account credentials (`ants-server auth leaf` writes them)",
        )?;
        let store_account = leaf_account(&store, scheme)?;
        if store_account == account || !trust.contains(&store_account) {
            bail!("{} are not for the store account of {}", store.display(), server_conf.display());
        }
        if leaf.shared {
            return Ok(Self { creds, account, store: (store, store_account), server_conf, system: None });
        }
        let system_path = leaf.system_creds.map_or_else(|| crate::auth::leaf_system_creds(&creds), Path::to_path_buf);
        let system = existing(&system_path, "system account credentials (`ants-server auth leaf` writes them)")?;
        let system_account = leaf_account(&system, scheme)?;
        if !trust
            .lines()
            .any(|line| line.trim().strip_prefix("system_account:").map(str::trim) == Some(&system_account))
        {
            bail!("{} are not for the system account of {}", system.display(), server_conf.display());
        }
        let system = Some((system, system_account));
        Ok(Self { creds, account, store: (store, store_account), server_conf, system })
    }
}

/// The `remotes` of the leaf node: the uplink to `uplinks` with `accounts`' credentials, then the store account's and
/// the system account's, if the colony has one to join, with TLS when `secure`.
fn remotes(leaf: &Leaf, uplinks: &[Uplink], secure: bool, accounts: &Accounts) -> Result<String> {
    let urls: Vec<String> = uplinks.iter().map(|u| quote(&u.url())).collect();
    let mut transport = String::new();
    if secure {
        // Explicit, so the uplink never falls back to plain text; nats-server also wants it with a proxy.
        match leaf.ca_file {
            Some(ca) => {
                let ca = existing(ca, "CA file")?;
                let _ = writeln!(transport, "      tls {{ ca_file: {} }}", quote(&ca.to_string_lossy()));
            }
            None => transport += "      tls {}\n",
        }
    }
    if let Some(proxy) = leaf.proxy {
        let _ = writeln!(transport, "      proxy {{ url: {} }}", quote(proxy));
    }
    let remote = |account: &str, creds: &Path| {
        format!(
            "    {{\n      urls: [{}]\n      account: {}\n      credentials: {}\n{transport}    }}\n",
            urls.join(", "),
            quote(account),
            quote(&creds.to_string_lossy()),
        )
    };
    // The uplink comes first: `read_uplink` takes the first credentials.
    let mut remotes = remote(&accounts.account, &accounts.creds);
    remotes += &remote(&accounts.store.1, &accounts.store.0);
    if let Some((creds, account)) = &accounts.system {
        remotes += &remote(account, creds);
    }
    Ok(remotes)
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Scheme {
    Tcp,
    Tls,
    Ws,
    Wss,
}

/// One hub URL of the leaf's remote, with the port spelled out: nats-server would put 7422 on any URL without one,
/// websocket ones included.
#[derive(Debug, PartialEq)]
struct Uplink {
    scheme: Scheme,
    host: String,
    port: u16,
    path: String,
}

impl Uplink {
    fn parse(raw: &str) -> Result<Self> {
        let bad = |why: &str| anyhow::anyhow!("uplink {raw:?}: {why}");
        let (scheme, rest) = raw.split_once("://").ok_or_else(|| bad("expected scheme://host[:port]"))?;
        let scheme = match scheme.to_ascii_lowercase().as_str() {
            "nats" | "nats-leaf" => Scheme::Tcp,
            "tls" => Scheme::Tls,
            "ws" => Scheme::Ws,
            "wss" => Scheme::Wss,
            _ => return Err(bad("use nats-leaf://, tls://, ws:// or wss://")),
        };
        if rest.contains(['?', '#']) {
            return Err(bad("a leaf node sends no query string or fragment"));
        }
        let (authority, path) = rest.find('/').map_or((rest, ""), |i| rest.split_at(i));
        if authority.contains('@') {
            return Err(bad("credentials go in --uplink-creds, not in the URL"));
        }
        let (host, port) = match authority.strip_prefix('[') {
            Some(v6) => {
                let (host, after) = v6.split_once(']').ok_or_else(|| bad("unclosed '['"))?;
                let port = match after {
                    "" => None,
                    after => Some(after.strip_prefix(':').ok_or_else(|| bad("invalid port"))?),
                };
                (format!("[{host}]"), port)
            }
            None => match authority.split_once(':') {
                Some((host, port)) => (host.to_owned(), Some(port)),
                None => (authority.to_owned(), None),
            },
        };
        if host.is_empty() || host == "[]" {
            return Err(bad("no host"));
        }
        let port = match port {
            Some(port) => port.parse().ok().filter(|p| *p != 0).ok_or_else(|| bad("invalid port"))?,
            None => match scheme {
                Scheme::Tcp | Scheme::Tls => LEAFNODE_PORT,
                Scheme::Ws => 80,
                Scheme::Wss => 443,
            },
        };
        let path = match scheme {
            Scheme::Ws | Scheme::Wss => path.trim_end_matches('/').to_owned(),
            _ if path.is_empty() || path == "/" => String::new(),
            _ => return Err(bad("only ws:// and wss:// uplinks have a path")),
        };
        Ok(Self { scheme, host, port, path })
    }

    fn url(&self) -> String {
        let scheme = match self.scheme {
            Scheme::Tcp => "nats-leaf",
            Scheme::Tls => "tls",
            Scheme::Ws => "ws",
            Scheme::Wss => "wss",
        };
        format!("{scheme}://{}:{}{}", self.host, self.port, self.path)
    }
}

fn check_proxy(proxy: &str) -> Result<()> {
    let Some((scheme, rest)) = proxy.split_once("://") else { bail!("--proxy {proxy:?}: expected http://host:port") };
    if !matches!(scheme, "http" | "https") {
        bail!("--proxy {proxy:?}: an HTTP CONNECT proxy, http:// or https://");
    }
    if rest.split('/').next().is_some_and(|authority| authority.contains('@')) {
        bail!("--proxy {proxy:?}: proxy credentials are not supported");
    }
    Ok(())
}

/// The team account of leaf uplink credentials, after checking they are ones (from `ants-server auth leaf`) that `scheme`
/// can use.
fn leaf_account(creds: &Path, scheme: Scheme) -> Result<String> {
    let text = fs::read_to_string(creds).with_context(|| format!("reading {}", creds.display()))?;
    let jwt = text
        .lines()
        .skip_while(|l| !l.contains("BEGIN NATS USER JWT"))
        .nth(1)
        .with_context(|| format!("{}: no user JWT", creds.display()))?;
    let claims: Value = jwt
        .split('.')
        .nth(1)
        .and_then(|payload| BASE64URL_NOPAD.decode(payload.trim().as_bytes()).ok())
        .and_then(|json| serde_json::from_slice(&json).ok())
        .with_context(|| format!("{}: unreadable user JWT", creds.display()))?;
    let needed = if matches!(scheme, Scheme::Ws | Scheme::Wss) { "LEAFNODE_WS" } else { "LEAFNODE" };
    let types = claims["nats"]["allowed_connection_types"].as_array();
    if !types.is_some_and(|types| types.iter().any(|t| t == needed)) {
        bail!("{} are not leaf uplink credentials; issue them with `ants-server auth leaf`", creds.display());
    }
    claims["nats"]["issuer_account"]
        .as_str()
        .or_else(|| claims["iss"].as_str())
        .map(str::to_owned)
        .with_context(|| format!("{}: no issuer in the user JWT", creds.display()))
}

/// `path` made absolute and checked to exist; `what` names it in the error.
fn existing(path: &Path, what: &str) -> Result<PathBuf> {
    let path = normalize(path)?;
    if !path.is_file() {
        bail!("{}: no such file; expected the {what}", path.display());
    }
    Ok(path)
}

/// `path` made absolute, with `.` and `..` resolved by name, as nats-server resolves includes (no symlinks followed).
fn normalize(path: &Path) -> Result<PathBuf> {
    let mut out = PathBuf::new();
    for component in std::path::absolute(path)?.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            c => out.push(c),
        }
    }
    Ok(out)
}

/// `target` relative to the directory `dir`, both absolute and normalized.
fn relative(dir: &Path, target: &Path) -> Result<PathBuf> {
    let common = dir.components().zip(target.components()).take_while(|(a, b)| a == b).count();
    if common == 0 {
        bail!("{} and {} share no root; nats-server needs a relative include", dir.display(), target.display());
    }
    let mut rel: PathBuf = dir.components().skip(common).map(|_| Component::ParentDir).collect();
    rel.extend(target.components().skip(common));
    Ok(rel)
}

#[cfg(test)]
mod tests;
