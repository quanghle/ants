//! A device of a human on a server with authentication, as a page of the web client is one: its credentials, the user
//! JWT of its NKey, read and checked before they connect ([`Credentials`]); the bus's public bootstrap credentials it
//! registers with ([`Bootstrap`]); its registration with `ants signer` as `ants login` asks for it
//! ([`registration`]); and the renewal of its credentials before they expire ([`renewal`]).
//!
//! The device's key signs where it is kept, which may hold it so that nothing reads it: what is to be signed leaves
//! here as bytes and its signature comes back, base64url without padding.

pub mod registration;
pub mod renewal;

use ants_proto::{
    BOARDS_BUCKET, DeviceId, FORGE_EVENTS, HUMANS_BUCKET, IDENTITIES_BUCKET, JsDomain, JwtError, MACHINES_BUCKET,
    Permissions, PermissionsVersion, TASK_QUEUE_BUCKET, TASKS_BUCKET, TEAM_DIRECTORY_KEY, TEAMS_BUCKET, THREADS_BUCKET,
    TRAIL_RUNS_BUCKET, UserId, is_web, js_domain_of, subject, verified_jwt, verify_user_jwt,
};
use chrono::{DateTime, Utc};
use data_encoding::{BASE32_NOPAD, BASE64URL_NOPAD};
use nkeys::KeyPair;
use serde::{Deserialize, Serialize};

use crate::client::Session;

/// The name a device's connection tells the server.
pub const CONNECTION_NAME: &str = "ants-web";

/// Why a device's credentials, its registration or their renewal failed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind", content = "detail")]
pub enum Error {
    /// The credentials, or an answer carrying them, are not what the device may connect with, and why.
    #[error("{0}")]
    Credentials(String),
    /// The bus's bootstrap credentials do not read.
    #[error("the bootstrap credentials: {0}")]
    Bootstrap(String),
    /// What was asked for cannot be sent, and why.
    #[error("{0}")]
    Invalid(String),
    /// The signer refused the registration or the renewal, and why.
    #[error("refused: {0}")]
    Refused(String),
    /// The signer sent a sign-in page other than the trusted GitHub's device login page, which is not shown.
    #[error(
        "the signer sent a sign-in page other than the device login page {trusted}: not shown; the page is to be \
         exported again with the GitHub the team signs in at"
    )]
    NotShown { trusted: String },
    #[error("the registration request expired without an answer")]
    Expired,
}

/// The public NKey (`U...`) of a user whose Ed25519 public key is `raw`, as a key kept where its seed cannot be read
/// gives it.
pub fn user_key(raw: &[u8]) -> Result<String, Error> {
    const PREFIX_BYTE_USER: u8 = 20 << 3;
    if raw.len() != 32 {
        return Err(Error::Invalid(format!("an Ed25519 public key has 32 bytes, not {}", raw.len())));
    }
    let mut bytes = Vec::with_capacity(35);
    bytes.push(PREFIX_BYTE_USER);
    bytes.extend_from_slice(raw);
    let crc = crc16(&bytes);
    bytes.extend(crc.to_le_bytes());
    Ok(BASE32_NOPAD.encode(&bytes))
}

/// The CRC-16 of an NKey: XMODEM's, polynomial 0x1021 from 0.
fn crc16(data: &[u8]) -> u16 {
    data.iter().fold(0, |crc, &byte| {
        (0..8)
            .fold(crc ^ (u16::from(byte) << 8), |crc, _| if crc & 0x8000 != 0 { (crc << 1) ^ 0x1021 } else { crc << 1 })
    })
}

/// What a device's credentials let a client do, which views it offers: each told by the rights the user JWT lists.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Capabilities {
    /// Read the team directory ([`crate::client::Client::teams`]).
    pub teams_read: bool,
    /// Create, change and delete teams, reading the ants and the humans they name.
    pub teams_write: bool,
    /// Read an ant's memories: request them on `ants.memories.*` and hear the answers on `ants.memoried.*`.
    pub memories_read: bool,
    /// Read the hub's ants version ([`crate::client::Client::hub_version`]): get the one record of the machine holding
    /// the account key.
    pub hub_version_read: bool,
    /// Read the tasks: the task log ([`crate::client::Client::task`]), which a pull request's linked threads are
    /// resolved from ([`crate::client::Client::pull_threads`]), the boards and the task queue, each by direct gets of
    /// its bucket, the log's stream info, and hearing the changes the three buckets' streams republish
    /// ([`subject::kv_republished`]).
    pub tasks_read: bool,
    /// Read the trail runs: direct gets of their bucket, its stream info, and hearing the changes its stream
    /// republishes ([`subject::kv_republished`]).
    pub trails_read: bool,
    /// Hear live forge events ([`crate::client::Client::forge_account`] and [`crate::client::Client::forge_pull`]).
    /// Requires subscription rights covering `ants.forge.>`.
    pub forge_read: bool,
    /// Ask the keeper for what it computes of the tasks, milestones, removal previews and why a task waits
    /// ([`crate::client::Client::read_tasks`]): publish on the human's own `ants.taskread` subject of the session's
    /// route and hear the answers on its reply subject ([`ants_proto::TaskReadRequest`]).
    #[serde(default)]
    pub taskread: bool,
    /// Read thread state and verify the human's assistant for home counts.
    #[serde(default)]
    pub home_read: bool,
    /// The permissions version the credentials carry, none on a server without authentication.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permissions_version: Option<PermissionsVersion>,
}

impl Capabilities {
    /// Everything, as on a server without authentication.
    pub fn all() -> Self {
        Self {
            teams_read: true,
            teams_write: true,
            memories_read: true,
            hub_version_read: true,
            tasks_read: true,
            trails_read: true,
            taskread: true,
            home_read: true,
            forge_read: true,
            permissions_version: None,
        }
    }

    /// What `rights`, of credentials for the hub's JetStream domain `domain` carrying the permissions version
    /// `version`, let a client do: each view's requests allowed. `web` tells a web device's credentials from a human
    /// CLI's, which read the tasks the keeper computes on subjects of their own ([`Session::web`]).
    pub fn of(
        human: &UserId,
        rights: &Permissions,
        domain: Option<&JsDomain>,
        version: Option<PermissionsVersion>,
        web: bool,
    ) -> Self {
        let api = crate::requests::api(domain);
        let whole = |bucket: &str| rights.publishes(&format!("{api}DIRECT.GET.{}", subject::kv_stream(bucket)));
        let put = match domain {
            Some(_) => format!("{api}{}", subject::kv(TEAMS_BUCKET, TEAM_DIRECTORY_KEY)),
            None => subject::kv(TEAMS_BUCKET, TEAM_DIRECTORY_KEY),
        };
        let humans =
            format!("{api}DIRECT.GET.{}.{}", subject::kv_stream(HUMANS_BUCKET), subject::kv(HUMANS_BUCKET, "x"));
        let holder = format!("{api}DIRECT.GET.{}.{}", subject::kv_stream(MACHINES_BUCKET), subject::account_holder());
        let info = |bucket: &str| rights.publishes(&format!("{api}STREAM.INFO.{}", subject::kv_stream(bucket)));
        let heard = |bucket: &str| rights.hears(&subject::kv_republished(bucket));
        let watched = |bucket: &str| whole(bucket) && heard(bucket);
        let teams_read = whole(TEAMS_BUCKET);
        Self {
            teams_read,
            teams_write: teams_read && rights.publishes(&put) && whole(IDENTITIES_BUCKET) && rights.publishes(&humans),
            memories_read: rights.publishes("ants.memories.x") && rights.hears("ants.memoried.x"),
            hub_version_read: rights.publishes(&holder),
            tasks_read: watched(TASKS_BUCKET)
                && info(TASKS_BUCKET)
                && watched(BOARDS_BUCKET)
                && watched(TASK_QUEUE_BUCKET),
            trails_read: watched(TRAIL_RUNS_BUCKET) && info(TRAIL_RUNS_BUCKET),
            taskread: if web {
                rights.publishes(&subject::taskread_web(human)) && rights.hears(&subject::taskread_web_reply(human))
            } else {
                rights.publishes(&subject::taskread_human(human)) && rights.hears(&subject::taskread_human_reply(human))
            },
            home_read: Permissions::web_home_keys(human)
                .iter()
                .all(|key| rights.publishes(&crate::requests::kv_get(domain, THREADS_BUCKET, key).subject))
                && rights.publishes(&crate::requests::grant_get(domain, human).subject)
                && [subject::assistant_records(), subject::revoked_devices()].iter().all(|key| {
                    rights
                        .publishes(&format!("{api}DIRECT.GET.{}.{key}", subject::kv_stream(ants_proto::DEVICES_BUCKET)))
                }),
            forge_read: rights.hears(FORGE_EVENTS),
            permissions_version: version,
        }
    }
}

/// The credentials of a device: the user JWT of its key, read and checked to be web credentials of a human, issued to
/// that key, of any permissions version.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Credentials {
    pub human: UserId,
    /// The device's NKey, `U...`.
    pub public_key: String,
    /// The account that issued them, `A...`.
    pub account: String,
    /// The device they are for.
    pub device: DeviceId,
    /// The hub's JetStream domain they were issued for, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub domain: Option<JsDomain>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issued_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<DateTime<Utc>>,
    /// What they let a client do, as their rights tell.
    pub capabilities: Capabilities,
}

impl Credentials {
    /// The credentials `jwt` holds for the key `public_key`, verified to be signed by `account` when given, else by
    /// the issuer the JWT names (the server checks that one); refused when they are expired, of another key, no web
    /// device's ([`ants_proto::WEB_TAG`]) or carry no device id. Their permissions version gates nothing: the views follow
    /// their rights ([`Capabilities`]).
    pub fn read(jwt: &str, public_key: &str, account: Option<&str>) -> Result<Self, Error> {
        let refused = |e: JwtError| Error::Credentials(e.to_string());
        let (claims, body) = verified_jwt(jwt).map_err(refused)?;
        let account = account.unwrap_or(&claims.iss);
        let now = u64::try_from(Utc::now().timestamp()).unwrap_or_default();
        let user = verify_user_jwt(jwt, [account], now).map_err(refused)?;
        if user.public_key != public_key {
            return Err(Error::Credentials(format!(
                "credentials of the key {}, not of this device's {public_key}",
                user.public_key
            )));
        }
        let tags = || user.tags.iter().map(String::as_str);
        if !is_web(tags()) {
            return Err(Error::Credentials(format!(
                "credentials of {} that are no web device's: issue them with `ants-server auth user {} --human --web \
                 --public-key {public_key}`",
                user.id, user.id
            )));
        }
        let version = PermissionsVersion::from_tags(tags());
        let Some(device) = DeviceId::from_tags(tags()) else {
            return Err(Error::Credentials(format!(
                "web credentials require a device id; reissue with \
                 `ants-server auth user {} --human --web --public-key {public_key}`",
                user.id
            )));
        };
        // A user JWT listing no subjects allowed allows them all.
        let allowed = |kind: &str| -> Vec<String> {
            let Some(allow) = body["nats"][kind]["allow"].as_array() else { return vec![">".to_owned()] };
            allow.iter().filter_map(|s| s.as_str()).map(str::to_owned).collect()
        };
        let rights = Permissions { publish: allowed("pub"), subscribe: allowed("sub") };
        let domain = js_domain_of(rights.publish.iter().map(String::as_str));
        let time = |secs: Option<u64>| secs.and_then(|s| DateTime::from_timestamp(i64::try_from(s).ok()?, 0));
        Ok(Self {
            device,
            capabilities: Capabilities::of(&user.id, &rights, domain.as_ref(), version, true),
            domain,
            human: user.id,
            public_key: user.public_key,
            account: claims.iss,
            issued_at: time(user.issued_at),
            expires_at: time(user.expires_at),
        })
    }

    /// Who a client on these credentials acts as.
    pub fn session(&self) -> Session {
        Session {
            human: self.human.clone(),
            domain: self.domain.clone(),
            account: Some(self.account.clone()),
            name: CONNECTION_NAME.to_owned(),
            capabilities: self.capabilities,
            web: true,
        }
    }

    /// When to ask for them renewed: once two thirds of their lifetime are past. None for credentials that never
    /// expire.
    pub fn renew_at(&self) -> Option<DateTime<Utc>> {
        let expires_at = self.expires_at?;
        let issued_at = self.issued_at.unwrap_or(expires_at);
        Some(issued_at + (expires_at - issued_at) * 2 / 3)
    }

    /// The command that revokes the device, on the machine holding the account keys.
    pub fn revoke_command(&self) -> String {
        format!("ants-server auth revoke --key {}", self.public_key)
    }
}

/// A client on a server without authentication acting as `human`, as the CLI without credentials acts as the `human`
/// of its config: it may do everything ([`Capabilities::all`]).
pub fn unauthenticated(human: UserId) -> Session {
    Session {
        human,
        domain: None,
        account: None,
        name: CONNECTION_NAME.to_owned(),
        capabilities: Capabilities::all(),
        web: true,
    }
}

/// The bus's public bootstrap credentials (`ants-server auth bootstrap`), with which a device asks `ants signer` to register
/// it. Their seed is public: the account's signature limits them to registration requests.
#[derive(Clone)]
pub struct Bootstrap {
    jwt: String,
    key: KeyPair,
    account: String,
}

impl Bootstrap {
    /// The bootstrap credentials of a `.creds` file's text, checked to be signed by their account and named
    /// [`ants_proto::BOOTSTRAP_USER`], of any permissions version.
    pub fn read(creds: &str) -> Result<Self, Error> {
        let invalid = |why: &str| Error::Bootstrap(why.to_owned());
        let jwt = creds_block(creds, "BEGIN NATS USER JWT").ok_or_else(|| invalid("no user JWT"))?;
        let seed = creds_block(creds, "BEGIN USER NKEY SEED").ok_or_else(|| invalid("no seed"))?;
        let key = KeyPair::from_seed(seed).map_err(|e| Error::Bootstrap(format!("the seed: {e}")))?;
        let (claims, _) = verified_jwt(jwt).map_err(|e| Error::Bootstrap(e.to_string()))?;
        if claims.name != ants_proto::BOOTSTRAP_USER {
            return Err(Error::Bootstrap(format!("credentials of {}, not the bus's bootstrap ones", claims.name)));
        }
        if claims.sub != key.public_key() {
            return Err(invalid("a seed of another key than their JWT's"));
        }
        Ok(Self { jwt: jwt.to_owned(), key, account: claims.iss })
    }

    pub fn jwt(&self) -> &str {
        &self.jwt
    }

    pub fn public_key(&self) -> String {
        self.key.public_key()
    }

    /// The account of the team, which issues the JWTs a registration takes.
    pub fn account(&self) -> &str {
        &self.account
    }

    /// The signature of `nonce`, the server's, base64url without padding.
    pub fn sign(&self, nonce: &[u8]) -> Result<String, Error> {
        let signature = self.key.sign(nonce).map_err(|e| Error::Bootstrap(e.to_string()))?;
        Ok(BASE64URL_NOPAD.encode(&signature))
    }
}

/// The line after the line of a `.creds` file's text naming `marker`.
fn creds_block<'a>(creds: &'a str, marker: &str) -> Option<&'a str> {
    let mut lines = creds.lines().map(str::trim);
    lines.find(|line| line.starts_with("---") && line.contains(marker))?;
    lines.find(|line| !line.is_empty()).filter(|line| !line.starts_with("---"))
}

#[cfg(test)]
mod tests;
