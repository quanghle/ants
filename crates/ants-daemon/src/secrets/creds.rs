//! Checking the credentials an ants process uses: whether `ants-server auth` issued them with the permissions of this
//! version ([`PERMISSIONS_VERSION`]) and whether they expire soon, each with the command that renews them: `ants renew`
//! over NATS for credentials that may ask for it ([`Finding::renewable`]), else `ants-server auth` on the machine holding the
//! account keys.
//!
//! The kind of credentials, and what renewing them takes, comes from the permissions their user JWT carries.

use std::path::Path;
use std::time::Duration;

use ants_proto::{
    AssistantOf, BoardPrefix, ChannelId, DeviceId, DeviceKey, ENROLL_INBOX, JsDomain, Machine, PERMISSIONS_VERSION,
    PermissionsVersion, UserId, WEBHOOKS_BUCKET, inbox_prefix, is_admin, is_web, subject, tagged_registered,
};
use anyhow::{Context as _, Result, anyhow, bail};
use data_encoding::BASE64URL_NOPAD;
use serde::Serialize;
use serde_json::Value;

mod file;

use self::file::creds_jwt;
pub(crate) use self::file::load_current;
pub use self::file::{Seed, jwt, load, load_xkey, seed_of, stored_text, text, xkey_block, xkey_of};

/// Credentials expiring within this long get a warning.
pub const EXPIRY_WARNING: Duration = Duration::from_hours(7 * 24);

/// How often a daemon checks its credentials again ([`recheck`]).
pub const RECHECK_EVERY: Duration = Duration::from_hours(24);

/// What credentials are for, with what renewing them takes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum Kind {
    Ant,
    Human,
    /// An ant that is the assistant `of` a human ([`ants_proto::AssistantOf`]), with
    /// [`ants_proto::Permissions::for_assistant`].
    Assistant {
        of: UserId,
    },
    /// A webhook of `ants webhook serve`, delivering to the ants of `to` and the channels of `channels`, and creating
    /// tasks on the boards of `boards`.
    Webhook {
        to: Vec<UserId>,
        channels: Vec<ChannelId>,
        #[serde(skip_serializing_if = "Vec::is_empty")]
        boards: Vec<BoardPrefix>,
    },
    ChannelManager,
    /// The keeper's credentials ([`ants_proto::Permissions::for_keeper`]).
    Keeper,
    /// The HTTP service's internal credentials.
    Server,
    /// Read-only credentials of a hook observing the bus's events ([`ants_proto::Permissions::for_observer`]).
    Observer,
    /// The forge's service credentials ([`ants_proto::Permissions::for_forge`]).
    Forge,
    /// The uplink of `machine`'s leaf node, carrying what its members may do.
    Leaf {
        machine: Machine,
        ants: Vec<UserId>,
        humans: Vec<UserId>,
        webhooks: Vec<UserId>,
        enroll_approver: bool,
        forge: bool,
        keeper: bool,
    },
    /// The system account uplink of `machine`'s leaf node, which `ants-server auth leaf` writes beside its uplink's
    /// credentials and through which `ants-server auth push` reaches the leaf.
    LeafSystem {
        machine: Machine,
    },
    /// The store account uplink of `machine`'s leaf node, which `ants-server auth leaf` writes beside its uplink's
    /// credentials and through which the hub sources the machine's outbox
    /// ([`ants_proto::Permissions::for_leaf_store`]).
    LeafStore {
        machine: Machine,
    },
    /// The host credentials of `machine`, with which its daemon writes the machine's record and takes its admin
    /// orders ([`ants_proto::Permissions::for_host`]).
    Host {
        machine: Machine,
    },
    /// Enrollment credentials of `ant`, for `ants-node add --enroll`.
    Enrollment {
        ant: UserId,
    },
    /// The bus's public bootstrap credentials, for `ants login` ([`ants_proto::Permissions::for_bootstrap`]).
    Bootstrap,
}

/// How the permissions version of credentials compares with [`PERMISSIONS_VERSION`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum VersionStatus {
    Current,
    /// Issued with an older version; renew or reissue before connecting.
    Outdated,
    /// Issued by a newer ants.
    Newer,
}

/// When credentials expire, seen at some time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Expiry {
    Never,
    Later,
    /// Within [`EXPIRY_WARNING`].
    Soon,
    Expired,
}

/// What a check of credentials found.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Finding {
    /// The name their user JWT carries.
    pub name: String,
    /// Their public key.
    pub key: String,
    #[serde(flatten)]
    pub kind: Kind,
    /// The permissions version they carry.
    pub version: PermissionsVersion,
    /// Seconds since the epoch; none for credentials that never expire.
    pub expires_at: Option<u64>,
    /// Seconds since the epoch they were issued, when their user JWT says.
    #[serde(skip)]
    pub issued_at: Option<u64>,
    /// The hub's JetStream domain they were issued for, if any.
    pub js_domain: Option<JsDomain>,
    /// The human's device they are for ([`DeviceId::tag`]), which a human's user JWT names; none for others.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub device: Option<DeviceId>,
    /// The encryption key of the human's device ([`DeviceKey::tag`]), if its user JWT binds one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub xkey: Option<DeviceKey>,
    /// Whether a registration granted them (`ants login`), as their user JWT says
    /// ([`ants_proto::REGISTERED_TAG`]): `ants signer` renews them, not `ants-server enroll renew`.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub registered: bool,
    /// Whether they are a human's carrying the admin role ([`ants_proto::ADMIN_TAG`]).
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub admin: bool,
    /// Whether they are a human's web device's ([`ants_proto::WEB_TAG`]), with the rights of
    /// [`ants_proto::Permissions::for_web`] only.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub web: bool,
}

impl Finding {
    /// The finding of the user JWT in a `.creds` file's text.
    pub fn from_creds(text: &str) -> Result<Self> {
        Self::from_jwt(creds_jwt(text).context("no user JWT")?)
    }

    /// The finding of a user JWT.
    pub fn from_jwt(jwt: &str) -> Result<Self> {
        Self::from_claims(&claims(jwt)?)
    }

    /// The finding of a user JWT's claims.
    pub fn from_claims(claims: &Value) -> Result<Self> {
        let text = |field: &str| claims[field].as_str().map(str::to_owned).with_context(|| format!("no {field}"));
        let (name, key) = (text("name")?, text("sub")?);
        let nats = &claims["nats"];
        let list = |value: &Value| -> Vec<String> {
            value.as_array().into_iter().flatten().filter_map(|s| s.as_str().map(str::to_owned)).collect()
        };
        let (publish, subscribe) = (list(&nats["pub"]["allow"]), list(&nats["sub"]["allow"]));
        let tags = list(&nats["tags"]);
        let leaf_only = {
            let types = list(&nats["allowed_connection_types"]);
            !types.is_empty() && types.iter().all(|t| t.starts_with("LEAFNODE"))
        };
        let mut kind = kind(&name, &publish, &subscribe, leaf_only)?;
        let tag_list = || tags.iter().map(String::as_str);
        match (AssistantOf::from_tags(tag_list()), &kind) {
            // An ant's rights and the traffic of the whole team to watch, as a human.
            (Some(of), Kind::Ant) if subscribe.iter().any(|s| s == subject::ALL) => kind = Kind::Assistant { of },
            (Some(of), _) => bail!("{name}'s credentials say it assists {of} without an assistant's permissions"),
            (None, _) => {}
        }
        let web = is_web(tag_list());
        if web {
            // Web credentials write no entry of the humans but their own, by which they are told from an ant's.
            let own_entry = name.parse::<UserId>().ok().map(|human| subject::human_entry(&human));
            if kind != Kind::Ant || !own_entry.is_some_and(|entry| publish.contains(&entry)) {
                bail!("{name}'s credentials say they are a web device's without a web device's permissions");
            }
            if is_admin(tag_list()) {
                bail!("{name}'s credentials are a web device's carrying the admin role, which none may");
            }
            kind = Kind::Human;
        }
        let device = DeviceId::from_tags(tag_list());
        if kind == Kind::Human && device.is_none() {
            bail!("a human's credentials without a device id");
        }
        let registered = kind == Kind::Human && tagged_registered(tag_list());
        let admin = kind == Kind::Human && is_admin(tag_list());
        Ok(Self {
            kind,
            version: PermissionsVersion::from_tags(tags.iter().map(String::as_str))
                .context("no permissions version")?,
            expires_at: claims["exp"].as_u64(),
            issued_at: claims["iat"].as_u64(),
            js_domain: js_domain(&publish),
            device,
            xkey: DeviceKey::from_tags(tags.iter().map(String::as_str)),
            registered,
            admin,
            web,
            name,
            key,
        })
    }

    pub fn version_status(&self) -> VersionStatus {
        match self.version.cmp(&PERMISSIONS_VERSION) {
            std::cmp::Ordering::Equal => VersionStatus::Current,
            std::cmp::Ordering::Greater => VersionStatus::Newer,
            std::cmp::Ordering::Less => VersionStatus::Outdated,
        }
    }

    /// When they expire, seen at `now` (seconds since the epoch): soon when within [`EXPIRY_WARNING`], or within a
    /// quarter of their lifetime when that is shorter, as the credentials of an ant added from a template with a
    /// `ttl` of a few days are.
    pub fn expiry(&self, now: u64) -> Expiry {
        let window = match (self.issued_at, self.expires_at) {
            (Some(iat), Some(exp)) => (exp.saturating_sub(iat) / 4).min(EXPIRY_WARNING.as_secs()),
            _ => EXPIRY_WARNING.as_secs(),
        };
        match self.expires_at {
            None => Expiry::Never,
            Some(exp) if exp <= now => Expiry::Expired,
            Some(exp) if exp - now <= window => Expiry::Soon,
            Some(_) => Expiry::Later,
        }
    }

    /// Who they are for, in words: `ant dev-a`, `the leaf node uplink of m1`, ...
    pub fn holder(&self) -> String {
        match &self.kind {
            Kind::Ant => format!("ant {}", self.name),
            Kind::Human if self.admin => format!("human {} (admin)", self.name),
            Kind::Human if self.web => format!("human {} (web device)", self.name),
            Kind::Human => format!("human {}", self.name),
            Kind::Assistant { of } => format!("ant {}, assistant of {of}", self.name),
            Kind::Webhook { .. } => format!("webhook {}", self.name),
            Kind::ChannelManager => "the channel manager".to_owned(),
            Kind::Keeper => "the keeper".to_owned(),
            Kind::Server => "the HTTP service".to_owned(),
            Kind::Observer => format!("observer {}", self.name),
            Kind::Forge => format!("forge {}", self.name),
            Kind::Leaf { machine, .. } => format!("the leaf node uplink of {machine}"),
            Kind::LeafSystem { machine } => format!("the system account uplink of the leaf node of {machine}"),
            Kind::LeafStore { machine } => format!("the store account uplink of the leaf node of {machine}"),
            Kind::Host { machine } => format!("the host of {machine}"),
            Kind::Enrollment { ant } => format!("the enrollment of {ant}"),
            Kind::Bootstrap => "the bootstrap credentials".to_owned(),
        }
    }

    /// The commands that renew them, in order, all but `ants-node leaf outbox` on the machine holding the account keys.
    pub fn renew(&self) -> Vec<String> {
        let domain = self.js_domain.as_ref().map_or_default(|d| format!(" --js-domain {d}"));
        let flags = |flag: &str, ids: &[UserId]| ids.iter().map(|id| format!(" --{flag} {id}")).collect::<String>();
        match &self.kind {
            Kind::Ant if let Some(builtin) = ants_proto::BuiltinAnt::from_id(&self.name) => {
                vec![format!("ants-server auth builtin {}{domain}", builtin.name())]
            }
            Kind::Ant => vec![format!("ants-server auth user {}{domain}", self.name)],
            Kind::Human if self.web => {
                vec![format!("ants-server auth user {} --human --web --public-key KEY{domain}", self.name)]
            }
            Kind::Human => {
                let admin = if self.admin { " --admin" } else { "" };
                vec![format!("ants-server auth user {} --human{admin}{domain}", self.name)]
            }
            Kind::Assistant { of } => vec![format!("ants-server auth user {} --assistant-of {of}{domain}", self.name)],
            Kind::Webhook { to, channels, boards } => {
                let channels: String = channels.iter().map(|c| format!(" --channel {c}")).collect();
                let boards: String = boards.iter().map(|b| format!(" --board {b}")).collect();
                vec![format!(
                    "ants-server auth user {} --webhook{}{channels}{boards}{domain}",
                    self.name,
                    flags("to", to)
                )]
            }
            Kind::ChannelManager => vec![format!("ants-server auth channel-manager{domain}")],
            Kind::Keeper => vec![format!("ants-server auth keeper{domain}")],
            Kind::Server => vec![format!("ants-server auth server{domain}")],
            Kind::Observer => vec![format!("ants-server auth user {} --observer{domain}", self.name)],
            Kind::Forge => vec![format!("ants-server auth user {} --forge{domain}", self.name)],
            Kind::Leaf { machine, ants, humans, webhooks, enroll_approver, forge, keeper } => {
                let members = format!("{}{}", flags("ant", ants), flags("human", humans));
                let approver = if *enroll_approver { " --enroll-approver" } else { "" };
                let forge = if *forge { " --forge" } else { "" };
                let keeper = if *keeper { " --keeper" } else { "" };
                let mut renew = vec![format!(
                    "ants-server auth leaf {machine}{members}{}{approver}{forge}{keeper}{domain}",
                    flags("webhook", webhooks)
                )];
                if !members.is_empty() {
                    renew.push(format!("ants-node leaf outbox {machine}{members}{domain}"));
                }
                renew
            }
            // They carry nothing of the members: those are in the uplink's credentials, leaf-<machine>.creds.
            Kind::LeafSystem { machine } | Kind::LeafStore { machine } => vec![format!(
                "ants-server auth leaf {machine} --ant ANT... --human HUMAN... --webhook WEBHOOK... [--js-domain DOMAIN]"
            )],
            Kind::Host { machine } => vec![format!("ants-server auth host {machine}{domain}")],
            Kind::Enrollment { ant } => vec![format!("ants-server auth enroll {ant}")],
            Kind::Bootstrap => vec!["ants-server auth bootstrap".to_owned()],
        }
    }

    /// Whether `other` are the same credentials as these, for another key or with other permissions: the same name,
    /// kind (members in any order, the human of an assistant, a human's web device), device, admin role and JetStream
    /// domain, as renewing keeps them.
    pub fn same_credentials(&self, other: &Finding) -> bool {
        fn sorted(kind: &Kind) -> Kind {
            let mut kind = kind.clone();
            match &mut kind {
                Kind::Webhook { to, channels, boards } => {
                    to.sort();
                    channels.sort();
                    boards.sort();
                }
                Kind::Leaf { ants, humans, webhooks, .. } => {
                    ants.sort();
                    humans.sort();
                    webhooks.sort();
                }
                _ => {}
            }
            kind
        }
        self.name == other.name
            && sorted(&self.kind) == sorted(&other.kind)
            && self.device == other.device
            && self.admin == other.admin
            && self.web == other.web
            && self.js_domain == other.js_domain
    }

    /// Whether the uplink user JWT `renewed` is `asked` renewed to carry `ant` or no longer carry it: for the same key,
    /// with the same others behind the leaf node. An answer to a request made before they changed is not.
    pub fn renews_uplink(renewed: &str, asked: &str, ant: &UserId) -> Result<bool> {
        let others = |jwt: &str| {
            let (claims, _) = ants_proto::verified_jwt(jwt)?;
            let mut finding = Self::from_jwt(jwt)?;
            if let Kind::Leaf { ants, .. } = &mut finding.kind {
                ants.retain(|other| other != ant);
            }
            Ok::<_, anyhow::Error>((claims.sub, finding))
        };
        let ((key, renewed), (asked_key, asked)) = (others(renewed)?, others(asked)?);
        Ok(key == asked_key && asked.same_credentials(&renewed))
    }

    /// Whether they may ask for their own renewal over NATS at `now` (`ants renew`): those of an ant, a human, a
    /// webhook, the channel manager or a leaf node's uplink, not expired, as the approver renews only credentials still
    /// valid.
    pub fn renewable(&self, now: u64) -> bool {
        let kind = !matches!(
            self.kind,
            Kind::LeafSystem { .. }
                | Kind::LeafStore { .. }
                | Kind::Host { .. }
                | Kind::Enrollment { .. }
                | Kind::Bootstrap
        );
        kind && self.expiry(now) != Expiry::Expired
    }

    /// The commands renewing them over NATS when they are at `path`: `ants renew` where they are used, then
    /// `ants-server enroll renew` on the machine holding the account key, which approves it, but for credentials a
    /// registration granted ([`Finding::registered`]), which `ants signer` there renews without a command.
    pub fn renew_over_nats(&self, path: &Path) -> Vec<String> {
        let renew = format!("ants renew {}", path.display());
        if self.registered {
            return vec![renew];
        }
        vec![renew, format!("ants-server enroll renew {}", self.name)]
    }

    /// How to renew them, in words: over NATS ([`Finding::renew_over_nats`]) when they are at `path` and
    /// [`Finding::renewable`] at `now`, else naming [`Finding::renew`], and `ants login` for credentials a registration
    /// granted; the page itself for a web device's a registration granted, which the page keeps.
    pub fn renew_hint(&self, path: Option<&Path>, now: u64) -> String {
        if self.web && self.registered {
            return "the page of the web client renews them while it is open, `ants signer` answering; once they \
                    expired, sign in on the page again to register its device anew"
                .to_owned();
        }
        if let Some(path) = path.filter(|_| self.renewable(now)) {
            if self.registered {
                return format!(
                    "renew them with `ants renew {}`, which `ants signer` answers for a device registered with \
                     `ants login`",
                    path.display()
                );
            }
            return format!(
                "renew them with `ants renew {}`, approved by `ants-server enroll renew {}` on the machine holding the account \
                 key",
                path.display(),
                self.name
            );
        }
        let renew = self.renew();
        let quoted: Vec<String> = renew.iter().map(|c| format!("`{c}`")).collect();
        match (&self.kind, quoted.as_slice()) {
            (Kind::Leaf { .. }, [issue, outbox]) => format!(
                "renew them on the machine holding the account keys with {issue}, put the new file in their place, \
                 restart the leaf node, then run {outbox} as a human"
            ),
            (Kind::LeafSystem { machine } | Kind::LeafStore { machine }, _) => format!(
                "renew them on the machine holding the account keys with {}, naming the members of the uplink \
                 credentials leaf-{machine}.creds, which it renews too, put the new files in their place and restart \
                 the leaf node",
                quoted.join(" and ")
            ),
            (Kind::Leaf { .. }, _) => format!(
                "renew them on the machine holding the account keys with {}, put the new file in their place and \
                 restart the leaf node",
                quoted.join(" and ")
            ),
            _ if self.registered => format!(
                "register the device again with `ants login --server URL --name {}`, or renew them on the machine holding \
                 the account keys with {} and put the new file in their place",
                self.name,
                quoted.join(" and ")
            ),
            _ => format!(
                "renew them on the machine holding the account keys with {} and put the new file in their place",
                quoted.join(" and ")
            ),
        }
    }

    /// What deserves a warning at `now`: an outdated or newer permissions version, and an expiry passed or within
    /// [`EXPIRY_WARNING`], except for enrollment credentials, short-lived by design, which only expire. One line each,
    /// with the [`Finding::renew_hint`] of credentials at `path`.
    pub fn warnings(&self, path: Option<&Path>, now: u64) -> Vec<String> {
        let mut warnings = Vec::new();
        let holder = self.holder();
        let version = self.version;
        match self.version_status() {
            VersionStatus::Outdated => warnings.push(format!(
                "the credentials of {holder} carry permissions version {version}, older than version \
                 {PERMISSIONS_VERSION} of this ants: incompatible; {}",
                self.renew_hint(path, now)
            )),
            VersionStatus::Newer => warnings.push(format!(
                "the credentials of {holder} carry permissions version {version}, newer than version \
                 {PERMISSIONS_VERSION} of this ants: upgrade ants"
            )),
            VersionStatus::Current => {}
        }
        let at = || self.expires_at.map_or_default(time);
        match self.expiry(now) {
            Expiry::Expired => warnings.push(format!(
                "the credentials of {holder} expired at {}; {}",
                at(),
                self.renew_hint(path, now)
            )),
            Expiry::Soon if !matches!(self.kind, Kind::Enrollment { .. }) => {
                warnings.push(format!(
                    "the credentials of {holder} expire at {}; {}",
                    at(),
                    self.renew_hint(path, now)
                ));
            }
            _ => {}
        }
        warnings
    }
}

/// Check the credentials file at `path` ([`Finding`]).
pub fn check(path: &Path) -> Result<Finding> {
    let text = file::read(path)?;
    Finding::from_creds(&text).with_context(|| format!("credentials {}", path.display()))
}

/// Whether the credentials file at `path` holds an assistant's credentials ([`Kind::Assistant`]); false without one,
/// or for one that does not check.
pub fn is_assistant(path: Option<&Path>) -> bool {
    path.is_some_and(|path| check(path).is_ok_and(|finding| matches!(finding.kind, Kind::Assistant { .. })))
}

/// The account that signed the credentials file at `path`: the issuer of its user JWT.
pub fn account(path: &Path) -> Result<String> {
    let text = file::read(path)?;
    let jwt = creds_jwt(&text).with_context(|| format!("credentials {} without a user JWT", path.display()))?;
    let claims = claims(jwt).with_context(|| format!("credentials {}", path.display()))?;
    claims["iss"]
        .as_str()
        .map(str::to_owned)
        .with_context(|| format!("credentials {} without an issuer", path.display()))
}

/// The subjects the credentials file at `path` allows publishing to.
pub fn publish_allowed(path: &Path) -> Result<Vec<String>> {
    let text = file::read(path)?;
    let jwt = creds_jwt(&text).with_context(|| format!("credentials {} without a user JWT", path.display()))?;
    let claims = claims(jwt).with_context(|| format!("credentials {}", path.display()))?;
    let allowed = claims["nats"]["pub"]["allow"].as_array().into_iter().flatten();
    Ok(allowed.filter_map(|s| s.as_str().map(str::to_owned)).collect())
}

/// The claims of a user JWT.
fn claims(jwt: &str) -> Result<Value> {
    let payload = jwt.trim().split('.').nth(1).context("a malformed user JWT")?;
    let payload = BASE64URL_NOPAD
        .decode(payload.trim_end_matches('=').as_bytes())
        .map_err(|e| anyhow!("a malformed user JWT: {e}"))?;
    serde_json::from_slice(&payload).context("a malformed user JWT")
}

/// The normal connection requires the current permissions version even if the server would still accept the JWT.
fn require_current(jwt: &str) -> Result<()> {
    let body = claims(jwt)?;
    let tags = body["nats"]["tags"].as_array().into_iter().flatten().filter_map(Value::as_str);
    let version = PermissionsVersion::from_tags(tags)
        .context("no permissions version; reissue credentials with `ants-server auth`")?;
    match version.cmp(&PERMISSIONS_VERSION) {
        std::cmp::Ordering::Equal => Ok(()),
        std::cmp::Ordering::Less => {
            bail!(
                "permissions version {version} is incompatible (expected {PERMISSIONS_VERSION}); renew or reissue credentials"
            )
        }
        std::cmp::Ordering::Greater => {
            bail!("permissions version {version} is incompatible (expected {PERMISSIONS_VERSION}); upgrade ants")
        }
    }
}

/// Log a warning for each of [`Finding::warnings`] of the credentials file at `path`; one that cannot be read is
/// left for the connection to report.
pub fn warn(path: &Path) {
    match (check(path), now()) {
        (Ok(finding), Some(now)) => {
            for warning in finding.warnings(Some(path), now) {
                tracing::warn!(creds = %path.display(), "{warning}");
            }
        }
        (Err(e), _) => tracing::debug!("checking credentials: {e:#}"),
        (_, None) => {}
    }
}

/// [`warn`] about the credentials file at `path` every [`RECHECK_EVERY`], for as long as it runs; never, without
/// one.
pub async fn recheck(path: Option<&Path>) {
    let Some(path) = path else { return std::future::pending().await };
    loop {
        tokio::time::sleep(RECHECK_EVERY).await;
        warn(path);
    }
}

/// A time in seconds since the epoch, as RFC 3339.
pub fn time(secs: u64) -> String {
    i64::try_from(secs)
        .ok()
        .and_then(|secs| chrono::DateTime::from_timestamp(secs, 0))
        .map_or_else(|| secs.to_string(), |t| t.to_rfc3339())
}

fn now() -> Option<u64> {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).ok().map(|d| d.as_secs())
}

/// The kind of credentials named `name` with these permissions; `leaf_only` when only a leaf node may connect with
/// them.
fn kind(name: &str, publish: &[String], subscribe: &[String], leaf_only: bool) -> Result<Kind> {
    let has = |list: &[String], s: &str| list.iter().any(|one| one == s);
    if leaf_only {
        let machine = name.trim_prefix("leaf-");
        let machine: Machine = machine.parse().map_err(|e| anyhow!("a leaf node's credentials named {name}: {e}"))?;
        if !subscribe.is_empty() && subscribe.iter().all(|s| s.starts_with("$SYS.")) {
            return Ok(Kind::LeafSystem { machine });
        }
        if has(publish, &format!("{}.>", machine.deliver_prefix())) {
            return Ok(Kind::LeafStore { machine });
        }
        // The keeper's inbox is no member's: `keeper` is a reserved name.
        let users = subscribe
            .iter()
            .filter_map(|s| s.strip_prefix("_INBOX.")?.strip_suffix(".>")?.parse::<UserId>().ok())
            .filter(|user| *user != UserId::keeper());
        // With a JetStream domain, an uplink allows KV writes in their domain form only.
        let domain = js_domain(publish);
        let has_kv = |kv: &str| {
            has(publish, kv) || domain.as_ref().is_some_and(|domain| has(publish, &format!("$JS.{domain}.API.{kv}")))
        };
        let (mut ants, mut humans, mut webhooks) = (Vec::new(), Vec::new(), Vec::new());
        for user in users {
            let user: UserId = user;
            if has_kv(&subject::colony(&user)) {
                ants.push(user);
            } else if has_kv(&subject::kv(WEBHOOKS_BUCKET, format_args!("{user}.>"))) {
                webhooks.push(user);
            } else {
                humans.push(user);
            }
        }
        let enroll_approver = has(subscribe, &format!("{ENROLL_INBOX}.>"));
        let forge = has(subscribe, &format!("{}.>", ants_proto::FORGE_INBOX));
        let keeper = has_kv(&subject::keeper_serving());
        return Ok(Kind::Leaf { machine, ants, humans, webhooks, enroll_approver, forge, keeper });
    }
    if let Some(machine) = name.strip_prefix("host-").and_then(|machine| machine.parse::<Machine>().ok())
        && has(publish, &subject::machine_record(&machine))
    {
        return Ok(Kind::Host { machine });
    }
    let user: UserId = name.parse().map_err(|e| anyhow!("credentials named {name:?}: {e}"))?;
    if user == UserId::channel_manager() {
        return Ok(Kind::ChannelManager);
    }
    if user == UserId::keeper() {
        return Ok(Kind::Keeper);
    }
    if user == UserId::server() && has(publish, "ants.>") && has(subscribe, "_INBOX.server.>") {
        return Ok(Kind::Server);
    }
    if name == ants_proto::BOOTSTRAP_USER && publish == [subject::ALL_LOGIN_REQUESTS] {
        return Ok(Kind::Bootstrap);
    }
    if let Some(ant) = name.strip_prefix("enroll-")
        && !publish.is_empty()
        && publish.iter().all(|s| s.starts_with("ants.enroll."))
    {
        return Ok(Kind::Enrollment { ant: ant.parse().map_err(|e| anyhow!("enrollment credentials {name}: {e}"))? });
    }
    if ants_proto::writes_human_entries(publish.iter().map(String::as_str)) {
        return Ok(Kind::Human);
    }
    if has(subscribe, subject::DEAD_ALL) {
        return Ok(Kind::Observer);
    }
    if has(publish, ants_proto::FORGE_EVENTS) {
        return Ok(Kind::Forge);
    }
    let (inbox, renewal) = (format!("{}.>", inbox_prefix(&user)), subject::renew_reply(name));
    if has(subscribe, &inbox) && subscribe.iter().all(|s| *s == inbox || *s == renewal) {
        let to = publish.iter().filter_map(|s| subject::parse_inbox(s).filter(|(_, from)| *from == user));
        let channels = publish.iter().filter_map(|s| subject::parse_chan(s).filter(|(_, from)| *from == user));
        let boards = publish.iter().filter_map(|s| subject::parse_taskadm_webhook(s).filter(|(from, _)| *from == user));
        return Ok(Kind::Webhook {
            to: to.map(|(to, _)| to).collect(),
            channels: channels.map(|(c, _)| c).collect(),
            boards: boards.map(|(_, board)| board).collect(),
        });
    }
    Ok(Kind::Ant)
}

/// The JetStream domain the publish allowances name, as [`ants_proto::Permissions::with_js_domain`] adds them.
fn js_domain(publish: &[String]) -> Option<JsDomain> {
    ants_proto::js_domain_of(publish.iter().map(String::as_str))
}

#[cfg(test)]
mod tests {
    use ants_proto::{Permissions, Role};
    use serde_json::json;

    use super::*;
    pub(super) use ants_test_support::user as p;

    pub(super) fn claims(name: &str, permissions: &Permissions, tags: &[String], exp: Option<u64>) -> Value {
        let mut claims = json!({
            "name": name,
            "sub": "UKEY",
            "nats": { "pub": { "allow": permissions.publish }, "sub": { "allow": permissions.subscribe }, "tags": tags },
        });
        if let Some(exp) = exp {
            claims["exp"] = exp.into();
        }
        claims
    }

    #[test]
    fn credentials_without_the_current_version_are_outdated_and_name_their_renewal() {
        let dev_a = p("dev-a");
        let domain: JsDomain = "hub".parse().unwrap();
        let ant = Permissions::for_user(&dev_a, Role::Ant).with_js_domain(Some(&domain));
        let current = PERMISSIONS_VERSION.tag();
        let older = PermissionsVersion(0).tag();
        let newer = PermissionsVersion(PERMISSIONS_VERSION.0 + 1).tag();
        let finding = |tags: &[String]| Finding::from_claims(&claims("dev-a", &ant, tags, None)).unwrap();

        let fresh = finding(std::slice::from_ref(&current));
        assert_eq!((fresh.kind.clone(), fresh.version_status()), (Kind::Ant, VersionStatus::Current));
        assert!(fresh.warnings(None, 0).is_empty());
        assert_eq!(fresh.renew(), ["ants-server auth user dev-a --js-domain hub"]);

        let outdated = finding(std::slice::from_ref(&older));
        assert_eq!(outdated.version_status(), VersionStatus::Outdated);
        let warnings = outdated.warnings(None, 0);
        assert!(
            warnings.len() == 1 && warnings[0].contains("`ants-server auth user dev-a --js-domain hub`"),
            "{warnings:?}"
        );
        assert!(warnings[0].contains("incompatible"), "{warnings:?}");
        let human = Permissions::for_user(&p("alice"), Role::Human);
        let tags = [older, DeviceId::generate().tag()];
        let human = Finding::from_claims(&claims("alice", &human, &tags, None)).unwrap();
        assert!(
            !human.warnings(None, 0)[0].contains("ants doctor"),
            "a human's renewal withdraws no right a service uses"
        );
        let ahead = finding(&[newer]);
        assert_eq!(ahead.version_status(), VersionStatus::Newer);
        assert!(ahead.warnings(None, 0)[0].contains("upgrade ants"), "{:?}", ahead.warnings(None, 0));
    }

    #[test]
    fn credentials_expiring_within_a_week_get_a_warning_and_enrollments_only_once_expired() {
        let dev_a = p("dev-a");
        let tags = [PERMISSIONS_VERSION.tag()];
        let ant = Permissions::for_user(&dev_a, Role::Ant);
        let now = 1_000_000_000;
        let week = EXPIRY_WARNING.as_secs();
        let at = |exp| Finding::from_claims(&claims("dev-a", &ant, &tags, exp)).unwrap();
        assert_eq!(at(None).expiry(now), Expiry::Never);
        assert_eq!(at(Some(now + week + 1)).expiry(now), Expiry::Later);
        assert!(at(Some(now + week + 1)).warnings(None, now).is_empty());
        let soon = at(Some(now + week));
        assert_eq!(soon.expiry(now), Expiry::Soon);
        let warnings = soon.warnings(None, now);
        assert!(
            warnings.len() == 1
                && warnings[0].contains("expire at")
                && warnings[0].contains("`ants-server auth user dev-a`")
        );
        let expired = at(Some(now));
        assert_eq!(expired.expiry(now), Expiry::Expired);
        assert!(expired.warnings(None, now)[0].contains("expired at"));

        let enrollment = Permissions::for_enrollment(&dev_a);
        let enroll = |exp| Finding::from_claims(&claims("enroll-dev-a", &enrollment, &tags, Some(exp))).unwrap();
        assert_eq!(enroll(now + 60).kind, Kind::Enrollment { ant: dev_a });
        assert!(enroll(now + 60).warnings(None, now).is_empty(), "enrollment credentials are short-lived by design");
        assert_eq!(enroll(now).renew(), ["ants-server auth enroll dev-a"]);
        assert_eq!(enroll(now).warnings(None, now).len(), 1);
    }

    #[test]
    fn credentials_of_a_few_days_warn_only_in_their_last_quarter() {
        let tags = [PERMISSIONS_VERSION.tag()];
        let ant = Permissions::for_user(&p("dev-a"), Role::Ant);
        let (iat, day) = (1_000_000_000, 86_400);
        let at = |lifetime: u64| {
            let finding = Finding::from_claims(&claims("dev-a", &ant, &tags, Some(iat + lifetime))).unwrap();
            Finding { issued_at: Some(iat), ..finding }
        };
        let week = at(7 * day);
        assert_eq!(week.expiry(iat), Expiry::Later, "within 7 days of expiry from the start, yet only a week long");
        assert_eq!(week.expiry(iat + 5 * day), Expiry::Later);
        assert_eq!(week.expiry(iat + 6 * day), Expiry::Soon);
        assert_eq!(week.expiry(iat + 7 * day), Expiry::Expired);
        assert_eq!(at(30 * day).expiry(iat + 22 * day), Expiry::Later, "a month's: the usual 7 days");
        assert_eq!(at(30 * day).expiry(iat + 24 * day), Expiry::Soon);
        let unknown = Finding { issued_at: None, ..at(7 * day) };
        assert_eq!(unknown.expiry(iat), Expiry::Soon, "without an issue time, 7 days");
    }

    #[test]
    fn credentials_name_ants_renew_until_they_expire() {
        let now = 1_000_000_000;
        let path = Path::new("/home/a/dev-a.creds");
        let ant = Permissions::for_user(&p("dev-a"), Role::Ant);
        let at = |version: u32, exp| {
            let tags = [PermissionsVersion(version).tag()];
            Finding::from_claims(&claims("dev-a", &ant, &tags, exp)).unwrap()
        };
        let soon = at(PERMISSIONS_VERSION.0, Some(now + 60));
        assert!(soon.renewable(now));
        let warning = &soon.warnings(Some(path), now)[0];
        assert!(
            warning.contains("`ants renew /home/a/dev-a.creds`, approved by `ants-server enroll renew dev-a`"),
            "{warning}"
        );
        assert!(soon.warnings(None, now)[0].contains("`ants-server auth user dev-a`"), "no path, no `ants renew`");
        assert_eq!(soon.renew_over_nats(path), ["ants renew /home/a/dev-a.creds", "ants-server enroll renew dev-a"]);
        let expired = at(PERMISSIONS_VERSION.0, Some(now));
        assert!(
            !expired.renewable(now) && expired.warnings(Some(path), now)[0].contains("`ants-server auth user dev-a`")
        );
        let older = at(0, None);
        assert!(older.renewable(now), "any version renews over NATS");
        assert!(older.warnings(Some(path), now)[0].contains("`ants renew /home/a/dev-a.creds`"));
        let enrollment = Permissions::for_enrollment(&p("dev-a"));
        let tags = [PERMISSIONS_VERSION.tag()];
        assert!(!Finding::from_claims(&claims("enroll-dev-a", &enrollment, &tags, None)).unwrap().renewable(now));
    }

    #[test]
    fn registered_credentials_name_ants_signer_not_ants_enroll_renew() {
        let now = 1_000_000_000;
        let path = Path::new("/home/a/alice.creds");
        let human = Permissions::for_user(&p("alice"), Role::Human);
        let at = |registered: bool, exp| {
            let mut tags = vec![PERMISSIONS_VERSION.tag(), DeviceId::generate().tag()];
            tags.extend(registered.then(|| ants_proto::REGISTERED_TAG.to_owned()));
            Finding::from_claims(&claims("alice", &human, &tags, Some(exp))).unwrap()
        };
        let registered = at(true, now + 60);
        assert!(registered.registered);
        assert_eq!(registered.renew_over_nats(path), ["ants renew /home/a/alice.creds"]);
        let warning = &registered.warnings(Some(path), now)[0];
        assert!(warning.contains("`ants renew /home/a/alice.creds`, which `ants signer` answers"), "{warning}");
        assert!(!warning.contains("ants-server enroll renew"), "{warning}");
        let expired = &at(true, now).warnings(Some(path), now)[0];
        assert!(expired.contains("`ants login --server URL --name alice`"), "{expired}");

        let issued = at(false, now + 60);
        assert!(!issued.registered, "issued with `ants-server auth user`");
        assert_eq!(issued.renew_over_nats(path), ["ants renew /home/a/alice.creds", "ants-server enroll renew alice"]);
        assert!(!at(false, now).warnings(Some(path), now)[0].contains("ants login"));

        let ant = Permissions::for_user(&p("dev-a"), Role::Ant);
        let tags = [PERMISSIONS_VERSION.tag(), ants_proto::REGISTERED_TAG.to_owned()];
        assert!(!Finding::from_claims(&claims("dev-a", &ant, &tags, None)).unwrap().registered, "only a human's");
    }

    #[test]
    fn a_web_device_s_credentials_are_a_human_s_told_by_their_tag_and_rights() {
        let web = Permissions::for_web(&p("alice"));
        let device = DeviceId::generate();
        let tags = [PERMISSIONS_VERSION.tag(), device.tag(), ants_proto::WEB_TAG.to_owned()];
        let finding = Finding::from_claims(&claims("alice", &web, &tags, None)).unwrap();
        assert_eq!(
            (&finding.kind, finding.device, finding.web, finding.admin),
            (&Kind::Human, Some(device), true, false)
        );
        assert_eq!(finding.holder(), "human alice (web device)");
        assert_eq!(finding.renew(), ["ants-server auth user alice --human --web --public-key KEY"]);
        assert!(serde_json::to_value(&finding).unwrap()["web"] == true);
        let hub: ants_proto::JsDomain = "hub".parse().unwrap();
        let in_domain = Permissions::for_web(&p("alice")).with_js_domain(Some(&hub));
        let in_domain = Finding::from_claims(&claims("alice", &in_domain, &tags, None)).unwrap();
        assert_eq!((in_domain.web, in_domain.js_domain.as_ref()), (true, Some(&hub)));
        assert!(!finding.same_credentials(&in_domain));

        let human = Permissions::for_user(&p("alice"), Role::Human);
        let full = Finding::from_claims(&claims("alice", &human, &tags[..2], None)).unwrap();
        assert!(!full.web && !full.same_credentials(&finding) && !finding.same_credentials(&full));
        assert!(serde_json::to_value(&full).unwrap().get("web").is_none());
        assert!(Finding::from_claims(&claims("alice", &human, &tags, None)).is_err(), "the tag with a human's rights");
        let ant = Permissions::for_user(&p("alice"), Role::Ant);
        assert!(Finding::from_claims(&claims("alice", &ant, &tags, None)).is_err(), "the tag with an ant's rights");
        let untagged = Finding::from_claims(&claims("alice", &web, &tags[..2], None)).unwrap();
        assert!(!untagged.web && untagged.kind != Kind::Human, "the rights without the tag are no human's");
        let no_device = [tags[0].clone(), tags[2].clone()];
        assert!(Finding::from_claims(&claims("alice", &web, &no_device, None)).is_err(), "no device");

        let registered = [&tags[..], &[ants_proto::REGISTERED_TAG.to_owned()]].concat();
        let page = Finding::from_claims(&claims("alice", &web, &registered, Some(1_000))).unwrap();
        assert!(page.web && page.registered);
        let path = Path::new("/home/alice/.config/ants/auth/alice.creds");
        for (path, now) in [(Some(path), 0), (Some(path), 2_000), (None, 0)] {
            let hint = page.renew_hint(path, now);
            assert!(!hint.contains("ants login") && !hint.contains(".creds"), "{hint}");
            assert!(hint.starts_with("the page of the web client renews them"), "{hint}");
        }
        let issued = finding.renew_hint(Some(path), 0);
        assert!(issued.starts_with("renew them with `ants renew /home/alice"), "{issued}");
        let admin = [tags[0].clone(), tags[1].clone(), tags[2].clone(), ants_proto::ADMIN_TAG.to_owned()];
        assert!(Finding::from_claims(&claims("alice", &web, &admin, None)).is_err(), "never the admin role");
    }

    #[test]
    fn only_the_user_jwt_makes_an_assistant_or_an_admin() {
        let assistant = Permissions::for_assistant(&p("pa"), &p("alice"));
        let tags = [PERMISSIONS_VERSION.tag(), "ants-assistant-of:alice".to_owned()];
        let finding = Finding::from_claims(&claims("pa", &assistant, &tags, None)).unwrap();
        assert_eq!((&finding.kind, finding.device, finding.admin), (&Kind::Assistant { of: p("alice") }, None, false));
        assert_eq!(finding.holder(), "ant pa, assistant of alice");
        assert_eq!(finding.renew(), ["ants-server auth user pa --assistant-of alice"]);
        assert!(finding.same_credentials(&finding.clone()));
        let ant = Permissions::for_user(&p("pa"), Role::Ant);
        assert!(Finding::from_claims(&claims("pa", &ant, &tags, None)).is_err(), "the tag without the permissions");
        let human = Permissions::for_user(&p("pa"), Role::Human);
        assert!(Finding::from_claims(&claims("pa", &human, &tags, None)).is_err(), "nor with a human's");

        let human = Permissions::for_user(&p("alice"), Role::Human);
        let tags = [PERMISSIONS_VERSION.tag(), DeviceId::generate().tag(), "ANTS-ADMIN".to_owned()];
        let admin = Finding::from_claims(&claims("alice", &human, &tags, None)).unwrap();
        assert!(admin.admin);
        assert_eq!(admin.holder(), "human alice (admin)");
        assert_eq!(admin.renew(), ["ants-server auth user alice --human --admin"]);
        assert!(serde_json::to_value(&admin).unwrap()["admin"] == true);
        let tags = [PERMISSIONS_VERSION.tag(), "ants-admin".to_owned()];
        assert!(!Finding::from_claims(&claims("dev-a", &ant, &tags, None)).unwrap().admin, "only a human's");
    }

    #[test]
    fn a_webhook_asking_for_its_renewal_is_still_a_webhook() {
        let hook = p("github");
        let destinations = [ants_proto::Destination::Ant(p("dev-a"))];
        let webhook = Permissions::for_webhook(&hook, &destinations);
        let tags = [PERMISSIONS_VERSION.tag()];
        let finding = Finding::from_claims(&claims("github", &webhook, &tags, None)).unwrap();
        assert_eq!(finding.kind, Kind::Webhook { to: vec![p("dev-a")], channels: vec![], boards: vec![] });
        let ant = Permissions::for_user(&hook, Role::Ant);
        assert_eq!(Finding::from_claims(&claims("github", &ant, &tags, None)).unwrap().kind, Kind::Ant);
    }

    #[test]
    fn host_credentials_name_their_machine_and_its_renewal() {
        let tags = [PERMISSIONS_VERSION.tag()];
        let machine: Machine = "Mac_mini".parse().unwrap();
        let domain: JsDomain = "hub".parse().unwrap();
        let host = Permissions::for_host(&machine).with_js_domain(Some(&domain));
        let finding = Finding::from_claims(&claims("host-Mac_mini", &host, &tags, None)).unwrap();
        assert_eq!(finding.kind, Kind::Host { machine });
        assert_eq!(finding.holder(), "the host of Mac_mini");
        assert_eq!(finding.renew(), ["ants-server auth host Mac_mini --js-domain hub"]);
        assert!(!finding.renewable(0), "only `ants-server auth host` renews them");
        let ant = Permissions::for_user(&p("host-m1"), Role::Ant);
        assert_eq!(Finding::from_claims(&claims("host-m1", &ant, &tags, None)).unwrap().kind, Kind::Ant);
    }

    #[test]
    fn a_creds_file_s_user_jwt_is_decoded() {
        let ant = Permissions::for_user(&p("dev-a"), Role::Ant);
        let text = |tags: &[String]| {
            let body = BASE64URL_NOPAD.encode(&serde_json::to_vec(&claims("dev-a", &ant, tags, Some(5))).unwrap());
            format!("-----BEGIN NATS USER JWT-----\nhead.{body}.sig\n------END NATS USER JWT------\n")
        };
        let finding = Finding::from_creds(&text(&[PERMISSIONS_VERSION.tag()])).unwrap();
        assert_eq!((finding.name.as_str(), finding.expires_at), ("dev-a", Some(5)));
        assert!(Finding::from_creds("no jwt").is_err());
        assert!(Finding::from_creds(&text(&[])).is_err(), "no permissions version");
        let human = Permissions::for_user(&p("alice"), Role::Human);
        let tags = [PERMISSIONS_VERSION.tag()];
        assert!(Finding::from_claims(&claims("alice", &human, &tags, None)).is_err(), "no device id");
    }
}
