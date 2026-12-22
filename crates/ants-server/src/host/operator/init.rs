//! `ants host operator init-offline`: the operator of a shared host, made where its root key can stay.
//!
//! The operator JWT, signed once by the root key, lists the one signing key the online service uses and sets
//! `strict_signing_key_usage`, so the NATS server accepts no account JWT signed by the root key itself: whatever the
//! service does online, the root key is not at risk of being used with it.

#[cfg(test)]
use std::path::Path;
use std::path::PathBuf;

use anyhow::{Context as _, Result, bail, ensure};
use nkeys::KeyPair;
use serde_json::json;

use crate::auth::{self, seed, signed, write_secret};

pub(crate) const ROOT_SEED: &str = "operator-root.nk";
pub(crate) const SIGNING_SEED: &str = "operator-signing.nk";
pub(crate) const SYSTEM_SEED: &str = "system.nk";
pub(crate) const OPERATOR_JWT: &str = "operator.jwt";
pub(crate) const SYSTEM_JWT: &str = "system.jwt";
pub(crate) const HUB_CONF: &str = "hub-base.conf";
pub(crate) const OPERATOR_TOML: &str = "operator.toml";

const NAME: &str = "ants-host";

/// `ants host operator init-offline`.
#[derive(clap::Args, Debug)]
pub(crate) struct Args {
    /// The new directory to write to (made if missing, and refused if it holds any of the files).
    #[arg(long, value_name = "DIR")]
    pub(crate) out: PathBuf,
    /// The origin the hub's WebSocket listener accepts browsers from, such as `https://ants.example.com`: written as its
    /// only `allowed_origins`. Without it, the hub-base.conf has no WebSocket listener.
    #[arg(long, value_name = "URL")]
    pub(crate) origin: Option<String>,
    /// The port of the hub's WebSocket listener, plain (a reverse proxy terminates TLS).
    #[arg(long, value_name = "PORT", default_value_t = 8080)]
    websocket_port: u16,
    /// Where the hub keeps the accounts pushed to its full resolver (absolute).
    #[arg(long, value_name = "DIR", default_value = "/var/lib/nats/resolver")]
    resolver_dir: PathBuf,
    /// Where the hub keeps JetStream (absolute).
    #[arg(long, value_name = "DIR", default_value = "/var/lib/nats/jetstream")]
    store_dir: PathBuf,
}

/// Make the host's operator in `args.out`.
pub(crate) fn offline(args: &Args) -> Result<()> {
    let out = &args.out;
    ensure!(
        args.resolver_dir.is_absolute() && args.store_dir.is_absolute(),
        "--resolver-dir and --store-dir are absolute"
    );
    if let Some(origin) = &args.origin {
        ensure!(
            origin.strip_prefix("https://").is_some_and(|authority| {
                !authority.contains(['/', '@', '?', '#', '"', '\\'])
                    && !authority.contains(char::is_whitespace)
                    && !authority.contains(char::is_control)
                    && url::Url::parse(origin).is_ok_and(|url| url.has_host())
            }),
            "--origin is an https:// origin without a path, such as https://ants.example.com"
        );
    }
    for name in [ROOT_SEED, SIGNING_SEED, SYSTEM_SEED, OPERATOR_JWT, SYSTEM_JWT, HUB_CONF, OPERATOR_TOML] {
        if out.join(name).exists() {
            bail!("{} already holds {name}", out.display());
        }
    }
    std::fs::create_dir_all(out).with_context(|| format!("creating {}", out.display()))?;
    #[cfg(unix)]
    std::fs::set_permissions(out, std::os::unix::fs::PermissionsExt::from_mode(0o700))?;

    let (root, signing, system) = (KeyPair::new_operator(), KeyPair::new_operator(), KeyPair::new_account());
    let operator_jwt = operator_jwt(&root, &signing, &system)?;
    let system_jwt = system_jwt(&signing, &system, auth::now()?)?;
    for (name, key) in [(ROOT_SEED, &root), (SIGNING_SEED, &signing), (SYSTEM_SEED, &system)] {
        write_secret(&out.join(name), &seed(key)?)?;
    }
    std::fs::write(out.join(OPERATOR_JWT), format!("{operator_jwt}\n"))?;
    std::fs::write(out.join(SYSTEM_JWT), format!("{system_jwt}\n"))?;
    std::fs::write(out.join(HUB_CONF), hub_conf(args, &operator_jwt, &system, &system_jwt))?;
    std::fs::write(out.join(OPERATOR_TOML), operator_toml())?;

    println!("operator root {} (keep {ROOT_SEED} offline)", root.public_key());
    println!("signing key   {} ({SIGNING_SEED}: deploy to the operator service alone)", signing.public_key());
    println!("system        {} ({SYSTEM_SEED}: deploy to the operator service alone)", system.public_key());
    println!("written to {}: {OPERATOR_JWT}, {SYSTEM_JWT}, {HUB_CONF}, {OPERATOR_TOML}", out.display());
    println!("include {HUB_CONF} from the hub's configuration; nats-server does not reload a change of its operator");
    Ok(())
}

/// The operator JWT: signed by `root`, naming `signing` as the only key that may sign accounts, and `system`.
pub(crate) fn operator_jwt(root: &KeyPair, signing: &KeyPair, system: &KeyPair) -> Result<String> {
    operator_jwt_with(root, &[signing], system)
}

/// [`operator_jwt`] with several signing keys, as while one is replaced by another.
pub(crate) fn operator_jwt_with(root: &KeyPair, signing: &[&KeyPair], system: &KeyPair) -> Result<String> {
    let keys: Vec<String> = signing.iter().map(|key| key.public_key()).collect();
    let nats = json!({
        "system_account": system.public_key(),
        "signing_keys": keys,
        "strict_signing_key_usage": true,
        "type": "operator",
        "version": 2,
    });
    signed(root, &root.public_key(), NAME, nats, Some(auth::now()?), None)
}

/// The system account's JWT, signed by `signing`. JetStream needs a system account in operator mode, and the operator
/// service connects to it.
pub(crate) fn system_jwt(signing: &KeyPair, system: &KeyPair, iat: u64) -> Result<String> {
    let limits = json!({ "conn": -1, "leaf": -1, "subs": -1, "data": -1, "payload": -1, "wildcards": true });
    // Under strict_signing_key_usage nats-server takes a user's JWT only from a signing key of its account, not from
    // the account's identity key, which signs the operator service's own system user: so the account lists it.
    let nats = json!({ "limits": limits, "signing_keys": [system.public_key()], "type": "account", "version": 2 });
    signed(signing, &system.public_key(), "SYS", nats, Some(iat), None)
}

fn hub_conf(args: &Args, operator_jwt: &str, system: &KeyPair, system_jwt: &str) -> String {
    let system_key = system.public_key();
    let websocket = args.origin.as_ref().map_or_else(String::new, |origin| {
        format!(
            "\n# Browsers connect through the reverse proxy that terminates TLS, from this origin only.\n\
             websocket {{\n  port: {}\n  no_tls: true\n  allowed_origins: [\"{origin}\"]\n}}\n",
            args.websocket_port
        )
    });
    format!(
        "# Written by `ants host operator init-offline`. Include it from the hub's configuration, which adds its\n\
         # listeners and cluster: include \"hub-base.conf\"\n\
         # nats-server does not reload a change of `operator`: restart it after a new operator JWT.\n\
         max_control_line: 65536\n\
         jetstream {{ store_dir: {store_dir:?} }}\n\
         feature_flags {{ js_ack_fc_v2: true, js_api_reply_v2: true }}\n\
         operator: {operator_jwt}\n\
         system_account: {system_key}\n\
         # Accounts are pushed to the full resolver by `ants host operator`, and deleted by it too.\n\
         resolver: {{\n  type: full\n  dir: {resolver_dir:?}\n  allow_delete: true\n  interval: \"2m\"\n}}\n\
         resolver_preload: {{\n  {system_key}: {system_jwt}\n}}\n\
         {websocket}",
        store_dir = args.store_dir.display().to_string(),
        resolver_dir = args.resolver_dir.display().to_string(),
    )
}

fn operator_toml() -> String {
    format!(
        "# The configuration of `ants host operator --config operator.toml`. Relative paths are this file's directory's.\n\
         \n\
         # The Unix socket the other services of the host (`ants host accounts`, `ants host signer`) ask over.\n\
         socket = \"/run/ants-operator/rpc.sock\"\n\
         # The hub the accounts are pushed to, as a user of its system account.\n\
         nats = \"nats://127.0.0.1:4222\"\n\
         signing_key = \"{SIGNING_SEED}\"\n\
         system_key = \"{SYSTEM_SEED}\"\n\
         db = \"operator.db\"\n\
         \n\
         # The services served, by the user each runs as: `accounts` may do everything, `signer` may show a colony and\n\
         # revoke users in it. Replace the user ids.\n\
         # [[peers]]\n\
         # uid = 0\n\
         # role = \"accounts\"\n\
         \n\
         # Limits of a colony's accounts by tier, read again on SIGHUP; each key left out keeps the default below.\n\
         # -1 is no limit; `streams` is at least 50.\n\
         [tiers.personal]\n\
         disk_storage = 1073741824\n\
         mem_storage = 67108864\n\
         streams = 64\n\
         consumer = 256\n\
         conn = 64\n\
         leaf = 0\n\
         \n\
         [tiers.team]\n\
         disk_storage = 10737418240\n\
         mem_storage = 268435456\n\
         streams = 128\n\
         consumer = 1024\n\
         conn = 256\n\
         leaf = 0\n"
    )
}

#[cfg(test)]
impl Args {
    /// The arguments of an operator written to `out`, its hub keeping its accounts in `resolver_dir` and JetStream in
    /// `store_dir`.
    pub(crate) fn for_test(out: &Path, resolver_dir: &Path, store_dir: &Path) -> Self {
        Self {
            out: out.to_owned(),
            origin: None,
            websocket_port: 8080,
            resolver_dir: resolver_dir.to_owned(),
            store_dir: store_dir.to_owned(),
        }
    }
}

/// The JWT in the file `path`.
#[cfg(test)]
pub(crate) fn read_jwt(path: &Path) -> String {
    std::fs::read_to_string(path).unwrap().trim().to_owned()
}
