//! Standalone native Ants device selection and Anthub sign-in proofs. No transport or provider is involved.

use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::mpsc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ants_native::{creds, profiles::Profiles};
use ants_proto::{DeviceId, UserId, UserJwt, writes_human_entries};
use nkeys::{KeyPair, KeyPairType};

mod store;

/// A manual reference or an Ants CLI profile selection supplied by the consumer.
#[derive(Clone, PartialEq, Eq)]
pub enum Source {
    /// Exactly this credentials file, including a stored reference.
    File(PathBuf),
    /// Ants config and an optional explicit local colony name.
    Managed { config: PathBuf, colony: Option<String> },
}

impl fmt::Debug for Source {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Source([redacted])")
    }
}

/// Read-only public metadata of one selection. The JWT and rotating subject are not stable device identity.
#[derive(Clone, PartialEq, Eq)]
pub struct Selection {
    source: Source,
    resolved_source: Source,
    profile: Option<String>,
    path: PathBuf,
    forge: Option<String>,
    issuer: String,
    member: UserId,
    device: Option<DeviceId>,
    subject: Option<String>,
}

impl fmt::Debug for Selection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Selection([redacted])")
    }
}

impl Selection {
    /// The source originally supplied, not inferred from a repository owner.
    pub fn source(&self) -> &Source {
        &self.source
    }
    /// The resolved local profile, when managed selection used one.
    pub fn profile(&self) -> Option<&str> {
        self.profile.as_deref()
    }
    /// The resolved credentials file, which remains required even for a stored seed.
    pub fn path(&self) -> &Path {
        &self.path
    }
    /// The selected Ants forge, when configured.
    pub fn forge(&self) -> Option<&str> {
        self.forge.as_deref()
    }
    /// The account that signed the JWT; the consumer checks issuer trust independently.
    pub fn issuer(&self) -> &str {
        &self.issuer
    }
    /// The member named by the user JWT.
    pub fn member(&self) -> &UserId {
        &self.member
    }
    /// The member name as a string for a consumer's local binding.
    pub fn member_name(&self) -> &str {
        self.member.as_str()
    }
    /// The device of a human terminal, when the manual JWT carries one.
    pub fn device(&self) -> Option<DeviceId> {
        self.device
    }
    /// The device ID when the credential names one.
    pub fn device_id(&self) -> Option<DeviceId> {
        self.device
    }
    /// The pinned subject for a manual credential without a device ID only.
    pub fn subject(&self) -> Option<&str> {
        self.subject.as_deref()
    }
}

/// One proof of local device possession; sensitive, and deliberately not serializable.
#[derive(PartialEq, Eq)]
pub struct Proof {
    jwt: String,
    at: u64,
    protocol: Option<u32>,
    signature: Vec<u8>,
}

impl fmt::Debug for Proof {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Proof([redacted])")
    }
}

impl Proof {
    /// The current user JWT.
    pub fn jwt(&self) -> &str {
        &self.jwt
    }
    /// Unix seconds sampled at signing.
    pub fn at(&self) -> u64 {
        self.at
    }
    /// The selected Anthub exchange protocol.
    pub fn protocol(&self) -> Option<u32> {
        self.protocol
    }
    /// Raw NKey signature bytes; Anthub encodes these as unpadded base64url.
    pub fn signature(&self) -> &[u8] {
        &self.signature
    }
}

/// Closed failures. None includes OS diagnostics, credential text or backend output.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    #[error("credential selection or file is absent")]
    Absent,
    #[error("credential selection is ambiguous or unknown")]
    Ambiguous,
    #[error("invalid credential selection or data")]
    Invalid,
    #[error("invalid forge origin")]
    InvalidOrigin,
    #[error("origin does not match the selected forge")]
    ForgeMismatch,
    #[error("credential selection is unreadable")]
    Unreadable,
    #[error("credential selection changed; select it again")]
    SelectionChanged,
    #[error("credentials have expired; renew them with Ants")]
    Expired,
    #[error("local clock is unavailable")]
    Clock,
    #[error("the OS credential store holds no key; restore the matching reference or enroll again")]
    MissingKey,
    #[error("the OS credential store is locked; unlock it separately")]
    Locked,
    #[error(
        "access to the OS credential store was denied; grant access outside Git (macOS: https://github.com/quanghle/ants/blob/main/docs/auth.md#macos-grant-anthub-access)"
    )]
    Denied,
    #[error("the OS credential store is unavailable or timed out")]
    Unavailable,
    #[error("noninteractive OS credential access is unsupported")]
    Unsupported,
    #[error("the signing key does not match the user JWT")]
    KeyMismatch,
    #[error("signing failed")]
    Signing,
}

/// Select one manual reference or managed Ants profile without opening the OS credential store.
pub fn select(source: Source) -> Result<Selection, Error> {
    let home = match &source {
        Source::File(_) => std::env::home_dir().unwrap_or_default(),
        Source::Managed { .. } => std::env::home_dir().ok_or(Error::Unreadable)?,
    };
    select_in(&source, &home).map(|(selection, _)| selection)
}

/// Make one sign-in proof. Freshly re-reads and checks the same selection and credential snapshot.
pub fn sign_in(selection: &Selection, origin: &str, protocol: Option<u32>) -> Result<Proof, Error> {
    sign_in_in(selection, origin, protocol, &Runtime::os())
}

struct Runtime<'a> {
    home: PathBuf,
    clock: &'a dyn Fn() -> Result<u64, Error>,
    store: Arc<dyn Store>,
    timeout: Duration,
}

impl Runtime<'_> {
    fn os() -> Runtime<'static> {
        Runtime {
            home: std::env::home_dir().unwrap_or_default(),
            clock: &clock,
            store: Arc::new(store::Os),
            timeout: Duration::from_secs(5),
        }
    }
}

trait Store: Send + Sync {
    fn get(&self, key: &str) -> Result<Option<String>, Error>;
}

fn clock() -> Result<u64, Error> {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|time| time.as_secs()).map_err(|_| Error::Clock)
}

#[derive(Clone, PartialEq, Eq)]
struct Snapshot {
    jwt: String,
    subject: String,
    issuer: String,
    member: UserId,
    device: Option<DeviceId>,
    human: bool,
    web: bool,
    exp: Option<u64>,
    iat: Option<u64>,
    nbf: Option<u64>,
    seed: StoredSeed,
}

#[derive(Clone, PartialEq, Eq)]
enum StoredSeed {
    Inline(String),
    Stored(String),
}

fn select_in(source: &Source, home: &Path) -> Result<(Selection, Snapshot), Error> {
    let (path, profile, forge, managed, resolved_source) = match source {
        Source::File(path) => {
            if path.as_os_str().is_empty() {
                return Err(Error::Invalid);
            }
            let resolved = std::path::absolute(path).map_err(|_| Error::Unreadable)?;
            (resolved.clone(), None, None, false, Source::File(resolved))
        }
        Source::Managed { config, colony } => {
            if config.as_os_str().is_empty() || colony.as_ref().is_some_and(String::is_empty) {
                return Err(Error::Invalid);
            }
            let config = std::path::absolute(config).map_err(|_| Error::Unreadable)?;
            let text = std::fs::read_to_string(&config).map_err(|e| file_error(e, Error::Absent))?;
            let profiles = Profiles::parse(&text, &config, home).map_err(|_| Error::Ambiguous)?;
            let selected = profiles.select(colony.as_deref()).map_err(|_| Error::Ambiguous)?;
            let resolved_source = Source::Managed { config, colony: colony.clone() };
            if let Some(selected) = selected {
                (selected.creds.clone(), Some(selected.name.clone()), selected.forge.clone(), true, resolved_source)
            } else {
                let path = profiles.creds.ok_or(Error::Absent)?;
                (path, None, profiles.forge, true, resolved_source)
            }
        }
    };
    if path.as_os_str().is_empty() {
        return Err(Error::Absent);
    }
    let snapshot = read(&path)?;
    if managed
        && (!snapshot.human
            || snapshot.web
            || snapshot.device.is_none()
            || !matches!(snapshot.seed, StoredSeed::Stored(_)))
    {
        return Err(Error::Invalid);
    }
    let selection = Selection {
        source: source.clone(),
        resolved_source,
        profile,
        path,
        forge,
        issuer: snapshot.issuer.clone(),
        member: snapshot.member.clone(),
        device: snapshot.device,
        subject: snapshot.device.is_none().then(|| snapshot.subject.clone()),
    };
    Ok((selection, snapshot))
}

fn read(path: &Path) -> Result<Snapshot, Error> {
    let text = std::fs::read_to_string(path).map_err(|e| file_error(e, Error::Absent))?;
    parse(&text)
}

fn file_error(e: std::io::Error, missing: Error) -> Error {
    if e.kind() == std::io::ErrorKind::NotFound { missing } else { Error::Unreadable }
}

fn parse(text: &str) -> Result<Snapshot, Error> {
    let (jwt, seed) = creds::signing(text).map_err(|_| Error::Invalid)?;
    let parts = jwt.split('.').collect::<Vec<_>>();
    if parts.len() != 3 || parts.iter().any(|part| part.is_empty() || part.contains('=')) {
        return Err(Error::Invalid);
    }
    let header = data_encoding::BASE64URL_NOPAD.decode(parts[0].as_bytes()).map_err(|_| Error::Invalid)?;
    let header: serde_json::Value = serde_json::from_slice(&header).map_err(|_| Error::Invalid)?;
    if header["typ"] != "JWT" || header["alg"] != "ed25519-nkey" {
        return Err(Error::Invalid);
    }
    let verified = UserJwt::verify(jwt).map_err(|_| Error::Invalid)?;
    if KeyPair::from_public_key(&verified.iss).map(|key| key.key_pair_type()).ok() != Some(KeyPairType::Account) {
        return Err(Error::Invalid);
    }
    if !verified.claims["nats"]["version"].is_null() && verified.claims["nats"]["version"] != 2 {
        return Err(Error::Invalid);
    }
    if !verified.claims["nats"]["tags"].is_null()
        && !verified.claims["nats"]["tags"].as_array().is_some_and(|tags| tags.iter().all(serde_json::Value::is_string))
    {
        return Err(Error::Invalid);
    }
    let member = verified.name.parse::<UserId>().map_err(|_| Error::Invalid)?;
    let tags = verified.tags.iter().map(String::as_str);
    let device_tags = tags.clone().filter(|tag| tag.starts_with(DeviceId::TAG)).collect::<Vec<_>>();
    let device = match device_tags.as_slice() {
        [] => None,
        [tag] => Some(DeviceId::from_tags([*tag]).ok_or(Error::Invalid)?),
        _ => return Err(Error::Invalid),
    };
    let publish = verified.claims["nats"]["pub"]["allow"].as_array().into_iter().flatten().filter_map(|v| v.as_str());
    let human = writes_human_entries(publish);
    let web = ants_proto::is_web(tags);
    let exp = timestamp(&verified.claims, "exp")?;
    let iat = timestamp(&verified.claims, "iat")?;
    let nbf = timestamp(&verified.claims, "nbf")?;
    let seed = match seed {
        creds::Seed::File(seed) => {
            if seed.is_empty() {
                return Err(Error::Invalid);
            }
            StoredSeed::Inline(seed.to_owned())
        }
        creds::Seed::Stored(key) => {
            if KeyPair::from_public_key(key).map(|key| key.key_pair_type()).ok() != Some(KeyPairType::User) {
                return Err(Error::Invalid);
            }
            StoredSeed::Stored(key.to_owned())
        }
    };
    Ok(Snapshot {
        jwt: jwt.to_owned(),
        subject: verified.sub,
        issuer: verified.iss,
        member,
        device,
        human,
        web,
        exp,
        iat,
        nbf,
        seed,
    })
}

fn timestamp(claims: &serde_json::Value, field: &str) -> Result<Option<u64>, Error> {
    match claims.get(field) {
        None => Ok(None),
        Some(value) => value.as_u64().map(Some).ok_or(Error::Invalid),
    }
}

fn sign_in_in(
    selection: &Selection,
    origin: &str,
    protocol: Option<u32>,
    runtime: &Runtime<'_>,
) -> Result<Proof, Error> {
    check_origin(origin)?;
    let (mut fresh, snapshot) = select_in(&selection.resolved_source, &runtime.home).map_err(|e| match e {
        Error::Absent | Error::Ambiguous | Error::Unreadable | Error::Invalid => Error::SelectionChanged,
        e => e,
    })?;
    fresh.source = selection.source.clone();
    if fresh != *selection {
        return Err(Error::SelectionChanged);
    }
    if let Some(forge) = &selection.forge
        && forge != origin
    {
        return Err(Error::ForgeMismatch);
    }
    let before = (runtime.clock)()?;
    if snapshot.exp.is_some_and(|exp| exp <= before) {
        return Err(Error::Expired);
    }
    if snapshot.iat.is_some_and(|iat| iat > before) || snapshot.nbf.is_some_and(|nbf| nbf > before) {
        return Err(Error::Invalid);
    }
    let result = (|| {
        let key = match &snapshot.seed {
            StoredSeed::Inline(seed) => KeyPair::from_seed(seed).map_err(|_| Error::Invalid)?,
            StoredSeed::Stored(key) => {
                if key != &snapshot.subject {
                    return Err(Error::KeyMismatch);
                }
                let seed = get(runtime, key)?.ok_or(Error::MissingKey)?;
                KeyPair::from_seed(seed.trim()).map_err(|_| Error::Invalid)?
            }
        };
        if key.key_pair_type() != KeyPairType::User || key.public_key() != snapshot.subject {
            return Err(Error::KeyMismatch);
        }
        let at = (runtime.clock)()?;
        if at < before {
            return Err(Error::Clock);
        }
        if snapshot.exp.is_some_and(|exp| exp <= at) {
            return Err(Error::Expired);
        }
        if snapshot.iat.is_some_and(|iat| iat > at) || snapshot.nbf.is_some_and(|nbf| nbf > at) {
            return Err(Error::Invalid);
        }
        let signature = key.sign(&statement(origin, at, protocol)).map_err(|_| Error::Signing)?;
        Ok((at, signature))
    })();
    let (mut after, current) = select_in(&selection.resolved_source, &runtime.home).map_err(|e| match e {
        Error::Absent | Error::Ambiguous | Error::Unreadable | Error::Invalid => Error::SelectionChanged,
        e => e,
    })?;
    after.source = selection.source.clone();
    if after != *selection || current != snapshot {
        return Err(Error::SelectionChanged);
    }
    let (at, signature) = result?;
    if (runtime.clock)()? < at {
        return Err(Error::Clock);
    }
    Ok(Proof { jwt: snapshot.jwt, at, protocol, signature })
}

fn get(runtime: &Runtime<'_>, key: &str) -> Result<Option<String>, Error> {
    let (tx, rx) = mpsc::sync_channel(1);
    let key = key.to_owned();
    // The backend is a fixed platform adapter in production; the thread is bounded for the caller.
    let store = Arc::clone(&runtime.store);
    std::thread::Builder::new()
        .spawn(move || {
            let _ = tx.send(store.get(&key));
        })
        .map_err(|_| Error::Unavailable)?;
    rx.recv_timeout(runtime.timeout).map_err(|_| Error::Unavailable)?
}

fn check_origin(origin: &str) -> Result<(), Error> {
    if origin.chars().any(|c| c.is_whitespace() || c.is_control()) || origin.contains(['?', '#']) {
        return Err(Error::InvalidOrigin);
    }
    if origin
        .split_once("://")
        .is_none_or(|(_, authority)| authority.contains(['/', '\\', '@']) || authority.ends_with(':'))
    {
        return Err(Error::InvalidOrigin);
    }
    let url = url::Url::parse(origin).map_err(|_| Error::InvalidOrigin)?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err(Error::InvalidOrigin);
    }
    Ok(())
}

fn statement(origin: &str, at: u64, protocol: Option<u32>) -> Vec<u8> {
    match protocol {
        Some(protocol) => format!("anthub-sign-in\n{origin}\n{at}\nprotocol={protocol}"),
        None => format!("anthub-sign-in\n{origin}\n{at}"),
    }
    .into_bytes()
}

#[cfg(test)]
mod tests;
