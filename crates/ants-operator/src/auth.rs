//! Bus credentials for NATS decentralized auth: one operator, the bus's account, and one user per ant or human whose
//! JWT carries the permissions of [`Permissions::for_user`] in its role.
//!
//! The streams, KV buckets and object stores live in an account of their own, the store account, the only one with
//! JetStream. It exports as services the JetStream API and every subject they store, and as streams the reply inboxes
//! JetStream delivers to; the bus's account imports them under the same names (`store`). So no subject a user
//! names as a reply, which the server answers in the bus's account, is a stored one.
//!
//! The operator and account seeds stay in the auth directory on the machine that issues credentials. The server
//! needs only `server.conf`; each machine gets the `.creds` file of the ants it runs, and its leaf node the uplink
//! credentials of [`issue_leaf_for`].
//!
//! When the hub has a JetStream domain, credentials are issued for it: they allow the JetStream API as
//! `$JS.<domain>.API`, the prefix every ants process then uses, besides the plain `$JS.API` the hub maps it to
//! ([`Permissions::with_js_domain`]); a leaf node's uplink credentials allow the domain form only
//! ([`Permissions::with_uplink_js_domain`]).

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use ants_proto::{BuiltinAnt, DEVICES_BUCKET, LeafRole, Permissions, REVOKED_DEVICES, Role, UserId};
use anyhow::{Context as _, Result, bail};
use nkeys::KeyPair;
use serde_json::json;

use self::claims::jwt;
pub use self::claims::user_jwt;
use self::files::{creds, load};
use self::short_lived::APPROVER_TTL;
use crate::credentials::issued::{self, Issued, Kind};
use crate::credentials::revoke;

pub use self::claims::{Claims, allows_all, check_signature, check_user_key, sign, verified};
pub use self::claims::{now, verified_body};
pub use self::claims::{signed, user_jwt_at};
pub(crate) use self::files::xseed;
pub use self::files::{creds_jwt, read_creds, read_seed, replace_creds, write_creds, write_seed};
pub use self::files::{replace_secret, seed, write_secret};
pub(crate) use self::issuing::device_key;
#[cfg(test)]
pub(crate) use self::issuing::issue_keeper_with;
pub use self::issuing::{
    Issue, Registered, issue_builtin, issue_channel_manager, issue_host, issue_keeper, sign_added, sign_builtin,
    sign_channel_manager, sign_host, sign_keeper, sign_ordered, sign_server, sign_user, sign_with,
};
pub use self::renewal::{Renewed, renew, renew_local_registered, renew_registered, renew_templated};
pub use self::short_lived::{approver_creds, issue_bootstrap, issue_enrollment, revoker_creds, signer_creds};
pub(crate) use self::short_lived::{
    device_entry_remover_creds, human_offboarder_creds, retired_consumer_creds, server_report_jwt, team_keeper_creds,
};
pub use self::spec::host_spec_for;
pub use self::spec::{host_spec, public_keys};
#[cfg(test)]
pub use self::uplink::issue_leaf;
pub use self::uplink::merge as merge_permissions;
pub use self::uplink::{
    check_leaf, extend_leaf, issue_leaf_for, leaf_store_creds, leaf_system_creds, leaf_user, shrink_leaf,
};

mod claims;
mod files;
mod issuing;
mod renewal;
mod short_lived;
mod spec;
mod store;
mod uplink;

pub(crate) const OPERATOR_SEED: &str = "operator.nk";
pub const ACCOUNT_SEED: &str = "account.nk";
pub const STORE_SEED: &str = "store.nk";
pub const SYSTEM_SEED: &str = "system.nk";
/// The operator and system account of a leaf node on a shared cluster, which only its own clients trust
/// ([`write_leaf_server_conf`]).
pub(crate) const LEAF_OPERATOR_SEED: &str = "leaf-operator.nk";
pub(crate) const LEAF_SYSTEM_SEED: &str = "leaf-system.nk";
pub const SERVER_CONF: &str = "server.conf";
/// What a leaf node on a shared cluster includes in place of [`SERVER_CONF`] ([`write_leaf_server_conf`]).
pub const LEAF_SERVER_CONF: &str = "leaf-server.conf";
const TEAM: &str = "ants";
const STORE: &str = "ants-store";
/// `max_control_line` of the servers that include [`SERVER_CONF`], hub and leaf nodes alike: a user JWT grows with the
/// length of its user's name and of the JetStream domain, which may each take 64 characters, and the longest, an
/// ant's, takes about 29 KB then.
const MAX_CONTROL_LINE: u32 = 64 * 1024;
/// The longest uplink user JWT of a leaf node ([`issue_leaf_for`]): within the 16 times the hub's `max_control_line`
/// nats-server takes in a leaf node's CONNECT line, and small enough for the replies carrying a renewed one (enrollment
/// approval, `ants signer`) to stay well within NATS's 1 MB `max_payload`.
const MAX_UPLINK_JWT: usize = 252 * 1024;
const _: () = assert!(MAX_UPLINK_JWT + 4 * 1024 <= 16 * MAX_CONTROL_LINE as usize);

/// The default auth directory, `~/.config/ants/auth`.
pub fn default_dir() -> Result<PathBuf> {
    Ok(std::env::home_dir().context("no home directory")?.join(".config/ants/auth"))
}

/// `dir`, else the `auth_dir` of the active colony (`crate::defaults::active`), else [`default_dir`].
pub fn team_dir(dir: Option<PathBuf>) -> Result<PathBuf> {
    match dir.or_else(|| crate::defaults::active().and_then(|active| active.auth_dir.clone())) {
        Some(dir) => Ok(dir),
        None => default_dir(),
    }
}

/// The keys of a bus: its operator, system account, store account and the bus's account.
struct Keys {
    operator: KeyPair,
    system: KeyPair,
    store: KeyPair,
    account: KeyPair,
}

impl Keys {
    fn load(dir: &Path) -> Result<Self> {
        Ok(Self {
            operator: load(&dir.join(OPERATOR_SEED))?,
            system: load(&dir.join(SYSTEM_SEED))?,
            store: load(&dir.join(STORE_SEED))?,
            account: load(&dir.join(ACCOUNT_SEED))?,
        })
    }
}

/// Fail when `dir` holds any file of a colony's keys, which a new colony would overwrite or mix with its own: the
/// mode of a directory is told by the files it holds ([`holds_colony`], [`holds_operator`]).
fn refuse_keys_held(dir: &Path) -> Result<()> {
    for name in [ACCOUNT_SEED, STORE_SEED, OPERATOR_SEED, SYSTEM_SEED, SERVER_CONF] {
        if dir.join(name).exists() {
            bail!("{} already holds account keys ({name})", dir.display());
        }
    }
    Ok(())
}

/// Create the operator and accounts in `dir` and write the `server.conf` that trusts them.
pub fn init(dir: &Path) -> Result<()> {
    refuse_keys_held(dir)?;
    fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let keys = Keys {
        operator: KeyPair::new_operator(),
        system: KeyPair::new_account(),
        store: KeyPair::new_account(),
        account: KeyPair::new_account(),
    };
    write_secret(&dir.join(OPERATOR_SEED), &seed(&keys.operator)?)?;
    write_secret(&dir.join(SYSTEM_SEED), &seed(&keys.system)?)?;
    write_secret(&dir.join(STORE_SEED), &seed(&keys.store)?)?;
    write_secret(&dir.join(ACCOUNT_SEED), &seed(&keys.account)?)?;
    fs::write(dir.join(SERVER_CONF), server_conf(&keys, None, &Revocations::default(), SERVER_CONF_HEADER)?)?;
    Ok(())
}

/// Create the seeds of the bus account and the store account of a colony on a shared cluster in `dir`, and nothing
/// else: the host of the cluster, which holds the operator, signs the two accounts' JWTs from their public keys and
/// the activation JWTs of [`host_spec`], and the seeds never leave `dir`.
pub fn init_shared(dir: &Path) -> Result<()> {
    refuse_keys_held(dir)?;
    fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    write_secret(&dir.join(STORE_SEED), &seed(&KeyPair::new_account())?)?;
    write_secret(&dir.join(ACCOUNT_SEED), &seed(&KeyPair::new_account())?)?;
    Ok(())
}

/// An account's public key and JWT, as `ants-server auth push` sends it.
pub type AccountJwt = (String, String);

/// The user keys each account revokes, each with its time (seconds since the epoch): JWTs of the key issued at or
/// before it are refused.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Revocations {
    /// Those of the bus's account.
    pub team: BTreeMap<String, u64>,
    /// Those of the store account: the store account uplinks of leaf nodes.
    pub store: BTreeMap<String, u64>,
    /// Those of the system account: the system account uplinks of leaf nodes.
    pub system: BTreeMap<String, u64>,
}

/// Write the `server.conf` of the bus in `dir` again, its accounts revoking the user keys of `revocations`. Returns
/// the bus's account's public key and JWT, then the store account's, the order a server already holding the accounts
/// takes them in: the bus's account's activation JWTs are good for the store account's earlier, public exports too,
/// while the store account's private ones refuse an importer without them; then the system account's, last, as
/// revoking a leaf node's system account uplink stops the leaf hearing the pushes.
pub fn write_server_conf(dir: &Path, revocations: &Revocations) -> Result<[AccountJwt; 3]> {
    require_operator(dir)?;
    let keys = Keys::load(dir)?;
    let path = dir.join(SERVER_CONF);
    let operator_jwt = kept_operator_jwt(&path, &keys.operator);
    files::replace_file(&path, &server_conf(&keys, operator_jwt.as_deref(), revocations, SERVER_CONF_HEADER)?)?;
    Ok([
        (keys.account.public_key(), account_jwt(&keys, &revocations.team)?),
        (keys.store.public_key(), store_jwt(&keys, &revocations.store)?),
        (keys.system.public_key(), system_jwt(&keys, &revocations.system)?),
    ])
}

/// The operator JWT already in the server configuration at `path`, if it is `operator`'s: nats-server reloads no
/// change of the trusted operator, so it stays.
fn kept_operator_jwt(path: &Path, operator: &KeyPair) -> Option<String> {
    let earlier = fs::read_to_string(path).unwrap_or_default();
    let operator = operator.public_key();
    earlier
        .lines()
        .find_map(|line| line.strip_prefix("operator: "))
        .filter(|jwt| verified(jwt).is_ok_and(|claims| claims.sub == operator && claims.iss == operator))
        .map(str::to_owned)
}

/// Write the `leaf-server.conf` of a leaf node on a shared cluster in `dir`: what the leaf node includes in place of
/// the hub's configuration, which a colony on a shared cluster does not hold. It trusts an operator and a system
/// account of the leaf node's own (`leaf-operator.nk` and `leaf-system.nk`, made on first use), which sign the bus
/// account's and the store account's JWTs from the colony's own keys, with the revocations of `dir`
/// (`revoke::live`), so the leaf node checks the credentials of its own clients against the colony's accounts
/// without the host's operator or system account, which no leaf node of a shared cluster reaches. Copy it to the
/// machine of the leaf node, and again after a revocation.
pub fn write_leaf_server_conf(dir: &Path) -> Result<PathBuf> {
    spec::check_colony(dir)?;
    let revocations = revoke::live(dir, now()?)?;
    for name in [LEAF_OPERATOR_SEED, LEAF_SYSTEM_SEED] {
        let path = dir.join(name);
        if !path.exists() {
            let key = if name == LEAF_OPERATOR_SEED { KeyPair::new_operator() } else { KeyPair::new_account() };
            write_secret(&path, &seed(&key)?)?;
        }
    }
    let keys = Keys {
        operator: load(&dir.join(LEAF_OPERATOR_SEED))?,
        system: load(&dir.join(LEAF_SYSTEM_SEED))?,
        store: load(&dir.join(STORE_SEED))?,
        account: load(&dir.join(ACCOUNT_SEED))?,
    };
    let path = dir.join(LEAF_SERVER_CONF);
    let operator_jwt = kept_operator_jwt(&path, &keys.operator);
    let text = server_conf(&keys, operator_jwt.as_deref(), &revocations, LEAF_SERVER_CONF_HEADER)?;
    files::replace_file(&path, &text)?;
    Ok(path)
}

/// Whether `text` is a [`LEAF_SERVER_CONF`] of [`write_leaf_server_conf`], not the bus's `server.conf`.
pub fn is_leaf_server_conf(text: &str) -> bool {
    text.starts_with(LEAF_SERVER_CONF_HEADER)
}

/// Whether `dir` holds the keys of a colony: the seeds of its bus account and of its store account, all a colony on a
/// shared cluster keeps ([`init_shared`]).
pub fn holds_colony(dir: &Path) -> bool {
    dir.join(ACCOUNT_SEED).is_file() && dir.join(STORE_SEED).is_file()
}

/// Whether `dir` holds the keys of a colony and, besides, those of the operator and system account its NATS server
/// trusts ([`init`]): the directory owns the server's accounts, not a host's. The seeds present tell the two apart.
pub fn holds_operator(dir: &Path) -> bool {
    holds_colony(dir) && dir.join(OPERATOR_SEED).is_file() && dir.join(SYSTEM_SEED).is_file()
}

/// Fail unless `dir` holds the operator and system account seeds ([`holds_operator`]): what signs an account JWT or
/// a leaf node's system account uplink is the NATS host's, on a shared cluster.
pub(crate) fn require_operator(dir: &Path) -> Result<()> {
    if !holds_operator(dir) {
        bail!(
            "{} holds no operator and system account keys (a colony on a shared cluster): the NATS host signs the \
             account JWTs and keeps their revocations",
            dir.display()
        );
    }
    Ok(())
}

/// Fail unless `dir` holds the keys of a colony ([`holds_colony`]), whatever cluster it is on.
pub(crate) fn require_colony(dir: &Path) -> Result<()> {
    if !holds_colony(dir) {
        bail!("{} holds no colony keys ({ACCOUNT_SEED}, {STORE_SEED}): run `ants-server auth init`", dir.display());
    }
    Ok(())
}

/// The public key of the store account in `dir`.
pub fn store_key(dir: &Path) -> Result<String> {
    Ok(load(&dir.join(STORE_SEED))?.public_key())
}

/// The public key of the bus's system account in `dir`, which only a colony holding the operator keeps.
pub fn system_key(dir: &Path) -> Result<String> {
    Ok(load(&dir.join(SYSTEM_SEED))?.public_key())
}

/// The public key of the bus's account in `dir`.
pub fn account_key(dir: &Path) -> Result<String> {
    Ok(load(&dir.join(ACCOUNT_SEED))?.public_key())
}

/// The text of short-lived credentials of the bus's system account, for `ants-server auth push` to update the account on a
/// server.
pub fn system_creds(dir: &Path) -> Result<String> {
    system_creds_of(&load(&dir.join(SYSTEM_SEED))?)
}

/// [`system_creds`] of the system account `system`.
pub fn system_creds_of(system: &KeyPair) -> Result<String> {
    let user = KeyPair::new_user();
    let exp = now()? + APPROVER_TTL.as_secs();
    let all = Permissions { publish: vec![">".to_owned()], subscribe: vec![">".to_owned()] };
    let jwt = user_jwt(system, &user.public_key(), "ants-auth", all, json!({}), Some(exp))?;
    Ok(creds(&jwt, &seed(&user)?))
}

/// The role `ants-server auth user` issues: a human's with `--human`, else an ant's.
pub fn role(human: bool) -> Role {
    if human { Role::Human } else { Role::Ant }
}

/// The ants and humans served on a machine, each in its role, without repeats: a name given as both is a human.
pub fn members(ants: &[UserId], humans: &[UserId]) -> Vec<(UserId, Role)> {
    let mut members: Vec<(UserId, Role)> = humans.iter().map(|h| (h.clone(), Role::Human)).collect();
    for ant in ants {
        if !members.iter().any(|(m, _)| m == ant) {
            members.push((ant.clone(), Role::Ant));
        }
    }
    members
}

/// Fail unless the ant `user` may get the credentials of the assistant of `human` on the bus in `dir`: `human` is one
/// the registry knows, `user` is neither a human nor an ant a manager added from a template, and
/// no credentials neither revoked nor expired make another ant `human`'s assistant or `user` another human's.
pub fn check_assistant(dir: &Path, user: &UserId, human: &UserId) -> Result<()> {
    if user == human {
        bail!("{user} cannot be its own assistant");
    }
    let issued = issued::issued(dir)?;
    let live = live_in(dir)?;
    let named = |i: &&issued::Issued, name: &UserId| i.name == name.as_str();
    if !issued.iter().any(|i| named(&i, human) && i.kind == issued::Kind::Human) {
        bail!(
            "{human} is not a human of the bus: issue its credentials with `ants-server auth user {human} --human` first"
        );
    }
    let mine = issued.iter().filter(|i| named(i, user));
    if let Some(i) = mine.clone().find(|i| i.kind == issued::Kind::Human) {
        bail!("{user} holds a human's credentials ({}); an assistant is an ant", i.key);
    }
    if mine.clone().any(|i| i.template.is_some()) {
        bail!("{user} is an ant a manager added from a template; such an ant cannot be an assistant");
    }
    let assisting = |i: &&issued::Issued| i.kind == issued::Kind::Assistant && live(i);
    if let Some(i) = mine.filter(assisting).find(|i| i.assistant_of.as_ref() != Some(human)) {
        let of = i.assistant_of.as_ref().map_or("another human", UserId::as_str);
        bail!("{user} is the assistant of {of} ({}): revoke those credentials first", i.key);
    }
    let mut others = issued.iter().filter(|i| !named(i, user) && i.assistant_of.as_ref() == Some(human));
    if let Some(i) = others.find(assisting) {
        bail!(
            "{} is already the assistant of {human} ({}); a human has one: revoke those credentials first",
            i.name,
            i.key
        );
    }
    Ok(())
}

/// Whether credentials the registry of `dir` records are neither revoked nor expired.
fn live_in(dir: &Path) -> Result<impl Fn(&Issued) -> bool> {
    let revoked = revoke::revoked(dir)?;
    let now = now()?;
    Ok(move |i: &Issued| !revoked.iter().any(|r| r.key == i.key) && i.expires_at.is_none_or(|exp| exp > now))
}

/// The ants of the bus in `dir` that are a human's assistant, as their credentials neither revoked nor expired make
/// them, each with its human.
fn assistants(dir: &Path) -> Result<BTreeMap<UserId, UserId>> {
    let live = live_in(dir)?;
    let issued = issued::issued(dir)?;
    let assisting = issued.into_iter().filter(|i| i.kind == Kind::Assistant && live(i));
    Ok(assisting.filter_map(|i| Some((i.name.parse().ok()?, i.assistant_of?))).collect())
}

/// The role of `member` of a leaf node, in `role` by the members kept, as [`Permissions::for_leaf`] takes it: an ant
/// among `assistants` is its human's assistant.
fn leaf_role<'a>(assistants: &'a BTreeMap<UserId, UserId>, member: &UserId, role: Role) -> LeafRole<'a> {
    match assistants.get(member) {
        Some(human) if !role.is_human() => LeafRole::AssistantOf(human),
        _ => role.into(),
    }
}

/// Fail when `user` is a name the bus reserves: [`UserId::channel_manager`], which no ant or human may take,
/// [`REVOKED_DEVICES`], under which the devices bucket keeps its revocation records, [`UserId::signer`], [`UserId::keeper`] and
/// [`ants_proto::BOOTSTRAP_USER`], the name of the public bootstrap credentials, which `ants-server auth revoke bootstrap`
/// revokes: those [`UserId::is_reserved`] holds.
pub fn check_not_reserved(user: &UserId) -> Result<()> {
    if !user.is_reserved() {
        return Ok(());
    }
    if let Some(builtin) = BuiltinAnt::from_id(user.as_str()) {
        bail!(
            "{user} is reserved for a built-in ant (`ants-server auth builtin {}`); choose another name",
            builtin.name()
        );
    }
    if *user == UserId::channel_manager() {
        bail!("{user} is reserved for the channel manager (`ants-server auth channel-manager`); choose another name");
    }
    if *user == UserId::keeper() {
        bail!("{user} is reserved for the keeper (`ants-server auth keeper`); choose another name");
    }
    if *user == UserId::server() {
        bail!("{user} is reserved for the HTTP service (`ants-server auth server`); choose another name");
    }
    if user.as_str() == REVOKED_DEVICES {
        bail!("{user} is reserved for the revocation records of {DEVICES_BUCKET}; choose another name");
    }
    if *user == UserId::signer() {
        bail!("{user} is reserved for the approval requests of `ants-server signer`; choose another name");
    }
    if user.as_str() == ants_proto::BOOTSTRAP_USER {
        bail!(
            "{user} is reserved for the public bootstrap credentials (`ants-server auth bootstrap`); choose another name"
        );
    }
    bail!("{user} is a reserved name; choose another name")
}

/// The comment heading the `server.conf` of the bus.
const SERVER_CONF_HEADER: &str =
    "# Written by `ants-server auth init`. Include it from the server configuration: include \"server.conf\"\n";
/// The comment heading a `leaf-server.conf`, which [`is_leaf_server_conf`] tells it by.
/// The fix of a hub lacking a feature flag the credentials need: both, as the server.conf of `ants-server auth init` has them.
pub(crate) const HUB_FLAGS_FIX: &str = "feature_flags { js_ack_fc_v2: true, js_api_reply_v2: true } in the hub's \
     nats-server configuration (the server.conf of `ants-server auth init` has it; whichever feature_flags block comes last, the \
     hub's own or server.conf's, replaces the other whole: leave the hub's own out, or keep both flags in it), then restart it: nats-server reloads no change of flags";

/// How the hub takes a new copy of server.conf: a reload, unless the copy changes its feature flags, which
/// nats-server reloads no change of, rejecting the whole reload, revocations included.
pub(crate) const RELOAD_SERVER_CONF: &str = "reload it (SIGHUP), or restart it if the copy changes its feature flags, \
     as the first server.conf turning on js_ack_fc_v2 and js_api_reply_v2 does: nats-server rejects such a reload \
     whole, revocations included";

const LEAF_SERVER_CONF_HEADER: &str = "# Written by `ants-server auth leaf` for a leaf node on a shared cluster: the leaf node's own operator signs these accounts.\n\
     # Include it from the leaf node's configuration (`ants-node leaf config` does), and copy it again after a revocation.\n";

/// The server configuration of an operator, a system account and the colony's two accounts, with `header`, and
/// `operator_jwt` if given, else a new one, and the feature flags the colony's credentials need of nats-server.
fn server_conf(keys: &Keys, operator_jwt: Option<&str>, revocations: &Revocations, header: &str) -> Result<String> {
    let Keys { operator, system, store, account } = keys;
    let operator_jwt = match operator_jwt {
        Some(jwt) => jwt.to_owned(),
        None => jwt(
            operator,
            &operator.public_key(),
            TEAM,
            json!({ "system_account": system.public_key(), "type": "operator", "version": 2 }),
            None,
        )?,
    };
    Ok(format!(
        "{header}\
         # Credentials carry their permissions in the CONNECT line, longer than the 4 KB nats-server allows by default.\n\
         max_control_line: {MAX_CONTROL_LINE}\n\
         # Credentials allow only v2 ack and flow control subjects, and hub outbox sourcing needs v2 JetStream API\n\
         # replies. Whichever feature_flags block comes last, the including configuration's or this one, replaces\n\
         # the other whole: leave the including configuration's out, or keep both flags in it.\n\
         # nats-server reloads no change of feature_flags: restart it after one.\n\
         feature_flags {{ js_ack_fc_v2: true, js_api_reply_v2: true }}\n\
         operator: {operator_jwt}\n\
         system_account: {system}\n\
         resolver: MEMORY\n\
         resolver_preload: {{\n  {system}: {system_jwt}\n  {store}: {store_jwt}\n  {account}: {account_jwt}\n}}\n",
        system = system.public_key(),
        system_jwt = system_jwt(keys, &revocations.system)?,
        store = store.public_key(),
        store_jwt = store_jwt(keys, &revocations.store)?,
        account = account.public_key(),
        account_jwt = account_jwt(keys, &revocations.team)?,
    ))
}

/// The JWT of the system account, revoking the user keys of `revocations` issued at or before their time. JetStream
/// needs a system account in operator mode; `ants-server auth push` connects to it, and leaf nodes join it to hear the pushes.
fn system_jwt(keys: &Keys, revocations: &BTreeMap<String, u64>) -> Result<String> {
    let limits = json!({ "conn": -1, "leaf": -1, "subs": -1, "data": -1, "payload": -1, "wildcards": true });
    let mut nats = json!({ "limits": limits, "type": "account", "version": 2 });
    if !revocations.is_empty() {
        nats["revocations"] = json!(revocations);
    }
    jwt(&keys.operator, &keys.system.public_key(), "SYS", nats, None)
}

/// The limits of an account, with JetStream if `jetstream`, else without.
fn limits(jetstream: bool) -> serde_json::Value {
    let storage = if jetstream { -1 } else { 0 };
    json!({
        "subs": -1, "data": -1, "payload": -1, "imports": -1, "exports": -1, "wildcards": true,
        "conn": -1, "leaf": -1,
        "mem_storage": storage, "disk_storage": storage, "streams": storage, "consumer": storage,
    })
}

/// The JWT of the store account: JetStream, exporting privately what the bus's account imports ([`store`]), and
/// revoking the user keys of `revocations` issued at or before their time.
fn store_jwt(keys: &Keys, revocations: &BTreeMap<String, u64>) -> Result<String> {
    let mut nats = json!({
        "limits": limits(true),
        "exports": store::exports(),
        "default_permissions": { "pub": {}, "sub": {} },
        "type": "account",
        "version": 2,
    });
    if !revocations.is_empty() {
        nats["revocations"] = json!(revocations);
    }
    jwt(&keys.operator, &keys.store.public_key(), STORE, nats, None)
}

/// The JWT of the bus's account, without JetStream of its own, importing the store account's with the activation JWTs
/// of the store account's key, and revoking the user keys of `revocations` issued at or before their time.
fn account_jwt(keys: &Keys, revocations: &BTreeMap<String, u64>) -> Result<String> {
    let mut nats = json!({
        "limits": limits(false),
        "imports": store::imports(&keys.store, &keys.account.public_key())?,
        "default_permissions": { "pub": {}, "sub": {} },
        "type": "account",
        "version": 2,
    });
    if !revocations.is_empty() {
        nats["revocations"] = json!(revocations);
    }
    jwt(&keys.operator, &keys.account.public_key(), TEAM, nats, None)
}

/// Write a misconfigured `server.conf` for `dir` whose bus account holds JetStream itself and has no store account,
/// to test `ants doctor`'s store-account check.
#[cfg(test)]
pub(crate) fn write_server_conf_team_jetstream(dir: &Path) -> Result<()> {
    let keys = Keys::load(dir)?;
    let nats = json!({
        "limits": limits(true),
        "default_permissions": { "pub": {}, "sub": {} },
        "type": "account",
        "version": 2,
    });
    let account_jwt = jwt(&keys.operator, &keys.account.public_key(), TEAM, nats, None)?;
    let conf = server_conf(&keys, None, &Revocations::default(), SERVER_CONF_HEADER)?;
    let conf: String = conf
        .lines()
        .filter(|line| !line.trim_start().starts_with(&keys.store.public_key()))
        .map(|line| match line.trim_start().strip_prefix(&format!("{}: ", keys.account.public_key())) {
            Some(_) => format!("  {}: {account_jwt}\n", keys.account.public_key()),
            None => format!("{line}\n"),
        })
        .collect();
    files::replace_file(&dir.join(SERVER_CONF), &conf)?;
    Ok(())
}

#[cfg(test)]
mod tests;
