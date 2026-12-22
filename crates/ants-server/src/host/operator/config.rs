//! The operator service's configuration, `operator.toml`: where it listens, the NATS server it pushes accounts to,
//! its keys, its database, the services it serves, and the limits of each tier of colony. Relative paths are the
//! configuration file's directory's.

use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result, bail, ensure};
use serde::Deserialize;

/// The fewest streams a colony's store account may be given: what the colony's own streams, KV buckets and object
/// stores need ([`crate::auth::host_spec`]'s `streams_min`).
pub(crate) const MIN_STREAMS: i64 = 50;

const MIB: i64 = 1 << 20;
const GIB: i64 = 1 << 30;

/// A service of the host that calls the operator, and so what it may ask.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Role {
    /// `ants host accounts`: creates, updates and deletes colonies' accounts, and pushes revocations.
    Accounts,
    /// `ants host signer`: pushes the revocations of the colonies it signs for, and reads their records.
    Signer,
}

/// A peer of the Unix socket, by the user it runs as.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Peer {
    pub(crate) uid: u32,
    pub(crate) role: Role,
}

/// The limits of the two accounts of a colony of a tier, as NATS counts them: -1 is no limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Tier {
    /// Bytes of file storage of the store account.
    pub(crate) disk_storage: i64,
    /// Bytes of memory storage of the store account.
    pub(crate) mem_storage: i64,
    /// Streams of the store account, at least [`MIN_STREAMS`].
    pub(crate) streams: i64,
    pub(crate) consumer: i64,
    /// Connections of the bus account.
    pub(crate) conn: i64,
    /// Subscriptions of the bus account.
    pub(crate) subs: i64,
    /// Leaf node connections of either account: 0 when the host permits no uplinks of leaf nodes.
    pub(crate) leaf: i64,
}

/// Which tier of colony: a person's own, or a team's.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum TierName {
    Personal,
    Team,
}

impl TierName {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Personal => "personal",
            Self::Team => "team",
        }
    }

    pub(crate) fn parse(name: &str) -> Option<Self> {
        match name {
            "personal" => Some(Self::Personal),
            "team" => Some(Self::Team),
            _ => None,
        }
    }
}

/// The limits of each tier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Tiers {
    pub(crate) personal: Tier,
    pub(crate) team: Tier,
}

impl Default for Tiers {
    fn default() -> Self {
        Self {
            personal: Tier {
                disk_storage: GIB,
                mem_storage: 64 * MIB,
                streams: 64,
                consumer: 256,
                conn: 64,
                subs: -1,
                leaf: 0,
            },
            team: Tier {
                disk_storage: 10 * GIB,
                mem_storage: 256 * MIB,
                streams: 128,
                consumer: 1024,
                conn: 256,
                subs: -1,
                leaf: 0,
            },
        }
    }
}

impl Tiers {
    pub(crate) fn get(&self, name: TierName) -> Tier {
        match name {
            TierName::Personal => self.personal,
            TierName::Team => self.team,
        }
    }
}

/// What operator.toml may set of a tier: the rest keeps the default.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct TierFile {
    disk_storage: Option<i64>,
    mem_storage: Option<i64>,
    streams: Option<i64>,
    consumer: Option<i64>,
    conn: Option<i64>,
    subs: Option<i64>,
    leaf: Option<i64>,
}

impl TierFile {
    fn over(self, name: &str, base: Tier) -> Result<Tier> {
        let tier = Tier {
            disk_storage: self.disk_storage.unwrap_or(base.disk_storage),
            mem_storage: self.mem_storage.unwrap_or(base.mem_storage),
            streams: self.streams.unwrap_or(base.streams),
            consumer: self.consumer.unwrap_or(base.consumer),
            conn: self.conn.unwrap_or(base.conn),
            subs: self.subs.unwrap_or(base.subs),
            leaf: self.leaf.unwrap_or(base.leaf),
        };
        for (field, value) in [
            ("disk_storage", tier.disk_storage),
            ("mem_storage", tier.mem_storage),
            ("consumer", tier.consumer),
            ("conn", tier.conn),
            ("subs", tier.subs),
            ("leaf", tier.leaf),
        ] {
            ensure!(value >= -1, "[tiers.{name}] {field} = {value}: a limit is -1 (none) or more");
        }
        ensure!(
            tier.streams == -1 || tier.streams >= MIN_STREAMS,
            "[tiers.{name}] streams = {}: a colony needs at least {MIN_STREAMS}",
            tier.streams
        );
        Ok(tier)
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct TiersFile {
    personal: Option<TierFile>,
    team: Option<TierFile>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    socket: PathBuf,
    mtls: Option<super::mtls::Config>,
    nats: String,
    #[serde(default = "default_signing_key")]
    signing_key: PathBuf,
    #[serde(default = "default_system_key")]
    system_key: PathBuf,
    #[serde(default = "default_db")]
    db: PathBuf,
    #[serde(default)]
    peers: Vec<Peer>,
    #[serde(default)]
    tiers: TiersFile,
}

fn default_signing_key() -> PathBuf {
    PathBuf::from("operator-signing.nk")
}

fn default_system_key() -> PathBuf {
    PathBuf::from("system.nk")
}

fn default_db() -> PathBuf {
    PathBuf::from("operator.db")
}

/// A loaded operator.toml.
#[derive(Debug, Clone)]
pub(crate) struct Config {
    /// The Unix socket the service listens on.
    pub(crate) socket: PathBuf,
    pub(super) mtls: Option<super::mtls::Config>,
    /// The NATS server the accounts are pushed to, as a user of its system account.
    pub(crate) nats: String,
    /// The seed of the operator's signing key (`O…`): what signs every account JWT.
    pub(crate) signing_key: PathBuf,
    /// The seed of the system account (`A…`): what signs the service's own system user.
    pub(crate) system_key: PathBuf,
    pub(crate) db: PathBuf,
    pub(crate) peers: Vec<Peer>,
    pub(crate) tiers: Tiers,
}

impl Config {
    pub(crate) fn load(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        let file: File = toml::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
        let dir = path.parent().unwrap_or(Path::new("."));
        let resolve = |p: PathBuf| if p.is_absolute() { p } else { dir.join(p) };
        ants_daemon::bus::check_url(&file.nats)?;
        if file.peers.is_empty() {
            bail!("{}: no [[peers]]: no service could ask the operator anything", path.display());
        }
        let defaults = Tiers::default();
        let personal = file.tiers.personal.unwrap_or_default().over("personal", defaults.personal)?;
        let team = file.tiers.team.unwrap_or_default().over("team", defaults.team)?;
        Ok(Self {
            socket: resolve(file.socket),
            mtls: file.mtls,
            nats: file.nats,
            signing_key: resolve(file.signing_key),
            system_key: resolve(file.system_key),
            db: resolve(file.db),
            peers: file.peers,
            tiers: Tiers { personal, team },
        })
    }
}

#[cfg(test)]
mod tests {
    use ants_test_support::{remove_scratch, scratch_dir};

    use super::*;

    fn load(text: &str) -> Result<Config> {
        let dir = scratch_dir("operator-config");
        let path = dir.join("operator.toml");
        std::fs::write(&path, text).unwrap();
        let config = Config::load(&path);
        remove_scratch(&dir);
        config
    }

    const BASE: &str =
        "socket = \"rpc.sock\"\nnats = \"nats://127.0.0.1:4222\"\n[[peers]]\nuid = 7\nrole = \"signer\"\n";

    #[test]
    fn a_configuration_takes_the_default_tiers_and_paths_beside_the_file() {
        let config = load(BASE).unwrap();
        assert_eq!(config.tiers, Tiers::default());
        assert_eq!(config.peers, [Peer { uid: 7, role: Role::Signer }]);
        assert!(config.socket.ends_with("rpc.sock") && config.socket.is_absolute());
        assert!(config.signing_key.ends_with("operator-signing.nk") && config.db.ends_with("operator.db"));
        assert_eq!((config.tiers.personal.streams, config.tiers.team.disk_storage), (64, 10 << 30));
    }

    #[test]
    fn a_tier_keeps_what_the_file_leaves_out_and_refuses_too_few_streams() {
        let config = load(&format!("{BASE}[tiers.team]\nconn = 1000\nleaf = 4\n")).unwrap();
        assert_eq!((config.tiers.team.conn, config.tiers.team.leaf), (1000, 4));
        assert_eq!(config.tiers.team.consumer, Tiers::default().team.consumer);
        assert_eq!(config.tiers.personal, Tiers::default().personal);
        let error = load(&format!("{BASE}[tiers.personal]\nstreams = 49\n")).unwrap_err().to_string();
        assert!(error.contains("at least 50"), "{error}");
        assert!(load(&format!("{BASE}[tiers.personal]\ndisk_storage = -2\n")).is_err());
        assert!(load(&format!("{BASE}[tiers.personal]\nstreams = -1\n")).is_ok());
    }

    #[test]
    fn a_configuration_naming_no_peer_or_an_unknown_key_is_refused() {
        assert!(
            load("socket = \"s\"\nnats = \"nats://127.0.0.1:4222\"\n").unwrap_err().to_string().contains("[[peers]]")
        );
        assert!(load(&format!("{BASE}colour = 1\n")).is_err());
        assert!(load(&format!("{BASE}[tiers.gold]\nconn = 1\n")).is_err());
        assert!(load(&BASE.replace("signer", "owner")).is_err());
    }
}
