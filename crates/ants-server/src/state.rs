//! Per-colony revocation epochs, replay guards and stream fences.

use std::collections::{HashMap, HashSet};
use std::io::Write as _;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use ants_proto::api::{Change, ChangeOp, EntityKind, ErrorCode, Revoked, Scope};
use ants_proto::{DeviceRevocation, UserId};
use anyhow::{Context as _, Result};
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;
use uuid::Uuid;

use crate::auth::Principal;
use crate::config::{Config, account_key};
use crate::{ApiResult, failure};

type Streams = HashMap<(String, Uuid), Stream>;

pub(crate) struct State {
    pub listen: SocketAddr,
    pub origins: HashSet<String>,
    pub colonies: HashMap<String, Arc<Colony>>,
    pub bus: Option<Bus>,
}

pub(crate) struct Bus {
    pub url: String,
    pub creds: std::path::PathBuf,
    pub js_domain: Option<ants_proto::JsDomain>,
    pub colony: String,
    connection: tokio::sync::OnceCell<(async_nats::Client, async_nats::jetstream::Context)>,
}

impl Bus {
    pub async fn connect(&self) -> Result<&async_nats::jetstream::Context> {
        let user = ants_proto::UserId::server();
        self.connection
            .get_or_try_init(|| {
                ants_daemon::bus::connect_for_account(
                    &self.url,
                    &self.creds,
                    self.js_domain.as_ref(),
                    &user,
                    "ants-server",
                    &self.colony,
                )
            })
            .await
            .map(|(_, js)| js)
    }
}

impl State {
    pub fn new(config: Config) -> Result<Self> {
        let mut keys: Vec<String> = config.colonies.into_keys().collect();
        if let Some(key) = config.colony {
            keys.push(key);
        }
        if keys.is_empty() {
            anyhow::bail!("[server] colony or colonies names the bus account public key (A...)");
        }
        if keys.iter().any(|key| !account_key(key)) {
            anyhow::bail!("[server] colony must be a bus account public key (A...)");
        }
        if config.nats.is_some() && keys.len() != 1 {
            anyhow::bail!(
                "[server] a bus connection is bound to one colony; configure separate listeners for multiple bus colonies"
            );
        }
        let bus = config.nats.zip(config.creds).map(|(url, creds)| Bus {
            url,
            creds,
            js_domain: config.js_domain,
            colony: keys[0].clone(),
            connection: tokio::sync::OnceCell::new(),
        });
        let state_dir = match config.state_dir {
            Some(path) => path,
            None => ants_daemon::config::default_path()?.with_file_name("server"),
        };
        let colonies = keys
            .into_iter()
            .map(|key| Ok((key.clone(), Arc::new(Colony::new(key, &state_dir)?))))
            .collect::<Result<_>>()?;
        Ok(Self {
            listen: config.listen.context("[server] listen")?,
            origins: config.allowed_origins.into_iter().collect(),
            colonies,
            bus,
        })
    }
}

struct Revocations {
    epoch: u64,
    restore_epoch: u64,
    keys: HashMap<String, u64>,
    targets: HashSet<Target>,
    roles: HashMap<String, RoleRecord>,
    nonces: HashMap<String, Instant>,
    streams: Streams,
    idempotency: HashMap<Uuid, (String, Vec<u8>)>,
    answers: HashMap<Uuid, u64>,
    responses: HashMap<Uuid, ResponseRecord>,
    cursor_key: Vec<u8>,
    home: HashMap<String, (u64, u64, chrono::DateTime<chrono::Utc>)>,
}

#[derive(Clone, Serialize, Deserialize)]
struct ResponseRecord {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

#[derive(Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
struct Target {
    key: Option<String>,
    name: Option<UserId>,
    device: Option<ants_proto::DeviceId>,
    role: Option<String>,
}

impl Target {
    fn from(report: &DeviceRevocation) -> Option<Self> {
        if report.name.is_none() && report.device.is_none() && report.role.is_none() {
            return None;
        }
        Some(Self {
            key: report.name.is_none().then(|| report.key.clone()),
            name: report.name.clone(),
            device: report.device,
            role: report.role.clone(),
        })
    }

    fn matches(
        &self,
        key: &str,
        name: &UserId,
        device: Option<ants_proto::DeviceId>,
        role: ants_proto::api::Role,
    ) -> bool {
        self.key.as_deref().is_none_or(|target| target == key)
            && self.name.as_ref().is_none_or(|target| target == name)
            && self.device.is_none_or(|target| Some(target) == device)
            && self.role.as_ref().is_none_or(|target| target == &role_name(role))
    }
}

struct Stream {
    owner: String,
    watches: bool,
    name: UserId,
    device: Option<ants_proto::DeviceId>,
    role: ants_proto::api::Role,
    issued: Option<u64>,
    tx: broadcast::Sender<Option<String>>,
}

#[derive(Serialize, Deserialize)]
struct Record {
    epoch: u64,
    #[serde(default)]
    restore_epoch: u64,
    keys: HashMap<String, u64>,
    targets: HashSet<Target>,
    roles: HashMap<String, RoleRecord>,
    idempotency: HashMap<Uuid, (String, Vec<u8>)>,
    #[serde(default)]
    answers: HashMap<Uuid, u64>,
    #[serde(default)]
    responses: HashMap<Uuid, ResponseRecord>,
    #[serde(default)]
    cursor_key: Vec<u8>,
}

#[derive(Clone, Serialize, Deserialize)]
struct RoleRecord {
    issued: u64,
    role: ants_proto::api::Role,
}

pub struct Colony {
    pub(crate) key: String,
    inner: Mutex<Revocations>,
    path: PathBuf,
    inflight: Mutex<HashMap<Uuid, std::sync::Weak<tokio::sync::Mutex<()>>>>,
    homes: Mutex<HashMap<UserId, std::sync::Weak<tokio::sync::Mutex<()>>>>,
}

impl Colony {
    fn new(key: String, dir: &Path) -> Result<Self> {
        std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
        let path = dir.join(format!("{key}.json"));
        let record = match std::fs::read(&path) {
            Ok(bytes) => {
                serde_json::from_slice::<Record>(&bytes).with_context(|| format!("reading {}", path.display()))?
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Record {
                epoch: 0,
                restore_epoch: 0,
                keys: HashMap::new(),
                targets: HashSet::new(),
                roles: HashMap::new(),
                idempotency: HashMap::new(),
                answers: HashMap::new(),
                responses: HashMap::new(),
                cursor_key: Vec::new(),
            },
            Err(error) => return Err(error).with_context(|| format!("reading {}", path.display())),
        };
        let colony = Self {
            key,
            inner: Mutex::new(Revocations {
                epoch: record.epoch,
                restore_epoch: record.restore_epoch,
                keys: record.keys,
                targets: record.targets,
                roles: record.roles,
                nonces: HashMap::new(),
                streams: HashMap::new(),
                idempotency: record.idempotency,
                answers: record.answers,
                responses: record.responses,
                cursor_key: record.cursor_key,
                home: HashMap::new(),
            }),
            path,
            inflight: Mutex::new(HashMap::new()),
            homes: Mutex::new(HashMap::new()),
        };
        Ok(colony)
    }

    pub fn epoch(&self) -> u64 {
        self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner).epoch
    }

    pub(crate) fn restore_epoch(&self) -> u64 {
        self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner).restore_epoch
    }

    pub(crate) fn inflight(&self, id: Uuid) -> std::sync::Arc<tokio::sync::Mutex<()>> {
        let mut inflight = self.inflight.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(held) = inflight.get(&id).and_then(std::sync::Weak::upgrade) {
            return held;
        }
        inflight.retain(|_, held| held.strong_count() != 0);
        let held = std::sync::Arc::new(tokio::sync::Mutex::new(()));
        inflight.insert(id, std::sync::Arc::downgrade(&held));
        held
    }

    pub(crate) fn home_guard(&self, human: &UserId) -> std::sync::Arc<tokio::sync::Mutex<()>> {
        let mut guards = self.homes.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(held) = guards.get(human).and_then(std::sync::Weak::upgrade) {
            return held;
        }
        guards.retain(|_, held| held.strong_count() != 0);
        let held = std::sync::Arc::new(tokio::sync::Mutex::new(()));
        guards.insert(human.clone(), std::sync::Arc::downgrade(&held));
        held
    }

    pub(crate) fn home_revision(&self, human: &UserId, fingerprint: u64) -> (u64, chrono::DateTime<chrono::Utc>) {
        let mut inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = inner.home.entry(human.to_string()).or_insert_with(|| (fingerprint, 0, chrono::Utc::now()));
        if entry.0 != fingerprint {
            entry.0 = fingerprint;
            entry.1 += 1;
            entry.2 = chrono::Utc::now();
        } else if entry.1 == 0 {
            entry.1 = 1;
        }
        (entry.1, entry.2)
    }

    pub(crate) fn cursor_codec(&self) -> Result<ants_proto::api::CursorCodec, ants_proto::api::CursorError> {
        let mut inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if inner.cursor_key.is_empty() {
            let (first, second) = (Uuid::new_v4(), Uuid::new_v4());
            let key = [first.as_bytes().as_slice(), second.as_bytes().as_slice()].concat();
            inner.cursor_key = key;
            if self.persist(&inner).is_err() {
                inner.cursor_key.clear();
                return Err(ants_proto::api::CursorError);
            }
        }
        ants_proto::api::CursorCodec::new(&[&inner.cursor_key])
    }

    pub(crate) fn check(&self, principal: &Principal) -> ApiResult<()> {
        let mut inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        inner.check(principal)?;
        let owner = principal.role_id();
        let issued = principal.user.issued_at.unwrap_or_default();
        if let Some(previous) = inner.roles.get(&owner) {
            if previous.role == principal.role {
                if issued <= previous.issued {
                    return Ok(());
                }
            } else if issued <= previous.issued {
                return Err(failure(ErrorCode::Fenced));
            }
        }
        let changed = inner.roles.get(&owner).is_some_and(|previous| previous.role != principal.role);
        let previous = inner.roles.insert(owner.clone(), RoleRecord { issued, role: principal.role });
        let epoch = inner.epoch;
        if changed {
            inner.epoch += 1;
        }
        if let Err(error) = self.persist(&inner) {
            if let Some(previous) = previous {
                inner.roles.insert(owner, previous);
            } else {
                inner.roles.remove(&owner);
            }
            inner.epoch = epoch;
            tracing::error!(%error, "persisting service authorization");
            return Err(failure(ErrorCode::Unavailable));
        }
        if changed {
            let closed: Vec<_> = inner
                .streams
                .keys()
                .filter(|id| inner.streams.get(*id).is_some_and(|stream| stream.owner == owner))
                .cloned()
                .collect();
            for id in closed {
                if let Some(stream) = inner.streams.remove(&id) {
                    let _ = stream.tx.send(Some(format!(
                        "event: revoked\ndata: {}\n\n",
                        serde_json::to_string(&Revoked { reason: "role_changed".into() })
                            .expect("revoked event serializes")
                    )));
                    let _ = stream.tx.send(None);
                }
            }
        }
        Ok(())
    }

    pub(crate) fn nonce(&self, principal: &Principal, nonce: &str) -> ApiResult<()> {
        let mut inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let key = format!("{}:{nonce}", principal.user.public_key);
        let now = Instant::now();
        inner.nonces.retain(|_, at| now.duration_since(*at) < Duration::from_secs(240));
        if inner.nonces.insert(key, now).is_some() {
            return Err(failure(ErrorCode::Replayed));
        }
        Ok(())
    }

    pub(crate) fn fence(&self, principal: &Principal, epoch: u64) -> ApiResult<()> {
        if self.epoch() == epoch {
            return Ok(());
        }
        let inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        inner.check(principal)?;
        if inner.roles.get(&principal.role_id()).is_some_and(|record| record.role != principal.role) {
            return Err(failure(ErrorCode::Fenced));
        }
        Ok(())
    }

    pub(crate) fn idempotency(&self, principal: &Principal, id: Uuid, body: &[u8]) -> ApiResult<()> {
        let inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some((key, prior)) = inner.idempotency.get(&id) {
            return if *key == principal.user.public_key && prior == body {
                Ok(())
            } else {
                Err(failure(ErrorCode::IdempotencyConflict))
            };
        }
        Ok(())
    }

    pub(crate) fn answer(&self, id: Uuid) -> Option<u64> {
        self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner).answers.get(&id).copied()
    }

    pub(crate) fn response(&self, id: Uuid) -> Option<hyper::Response<crate::Body>> {
        let inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let stored = inner.responses.get(&id)?;
        let mut response = hyper::Response::new(crate::Body::new(http_body_util::Full::new(hyper::body::Bytes::from(
            stored.body.clone(),
        ))));
        *response.status_mut() = hyper::StatusCode::from_u16(stored.status).ok()?;
        for (key, value) in &stored.headers {
            if let (Ok(key), Ok(value)) =
                (hyper::header::HeaderName::from_bytes(key.as_bytes()), hyper::header::HeaderValue::from_str(value))
            {
                response.headers_mut().insert(key, value);
            }
        }
        Some(response)
    }

    pub(crate) fn remember_response(
        &self,
        principal: &Principal,
        id: Uuid,
        response: &hyper::Response<crate::Body>,
        body: Vec<u8>,
        request: &[u8],
    ) -> Result<()> {
        let stored = ResponseRecord {
            status: response.status().as_u16(),
            headers: response
                .headers()
                .iter()
                .filter_map(|(key, value)| value.to_str().ok().map(|value| (key.to_string(), value.to_owned())))
                .collect(),
            body,
        };
        let mut inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let prior_request = inner.idempotency.insert(id, (principal.user.public_key.clone(), request.to_vec()));
        let epoch = inner.epoch;
        let prior_answer = inner.answers.insert(id, epoch);
        let previous = inner.responses.insert(id, stored);
        if let Err(error) = self.persist(&inner) {
            if let Some(previous) = prior_request {
                inner.idempotency.insert(id, previous);
            } else {
                inner.idempotency.remove(&id);
            }
            if let Some(previous) = prior_answer {
                inner.answers.insert(id, previous);
            } else {
                inner.answers.remove(&id);
            }
            if let Some(previous) = previous {
                inner.responses.insert(id, previous);
            } else {
                inner.responses.remove(&id);
            }
            return Err(error);
        }
        Ok(())
    }

    pub(crate) fn revoke(&self, revocation: DeviceRevocation) -> Result<()> {
        let mut inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let target = Target::from(&revocation);
        let previous = inner.keys.get(&revocation.key).copied();
        let key_changed = target.is_none() && previous.is_none_or(|at| at < revocation.revoked_at);
        if key_changed {
            inner.keys.insert(revocation.key.clone(), revocation.revoked_at);
        }
        let target_changed = target.as_ref().is_some_and(|target| inner.targets.insert(target.clone()));
        if !key_changed && !target_changed {
            return Ok(());
        }
        inner.epoch += 1;
        if let Err(error) = self.persist(&inner) {
            if key_changed {
                if let Some(previous) = previous {
                    inner.keys.insert(revocation.key, previous);
                } else {
                    inner.keys.remove(&revocation.key);
                }
            }
            if target_changed && let Some(target) = &target {
                inner.targets.remove(target);
            }
            inner.epoch -= 1;
            return Err(error);
        }
        let event = Change {
            scope: Scope::new("revocations").expect("constant scope"),
            kind: EntityKind::Revocation,
            key: revocation.key.clone(),
            rev: inner.epoch,
            op: ChangeOp::Put,
            body: serde_json::to_value(&revocation).ok(),
        };
        let data = format!("event: change\ndata: {}\n\n", serde_json::to_string(&event).unwrap_or_default());
        for ((owner, _), stream) in &inner.streams {
            if stream.watches
                && !matches_report(&revocation, owner, &stream.name, stream.device, stream.role, stream.issued)
            {
                let _ = stream.tx.send(Some(data.clone()));
            }
        }
        let closed: Vec<_> = inner
            .streams
            .iter()
            .filter(|((owner, _), stream)| {
                matches_report(&revocation, owner, &stream.name, stream.device, stream.role, stream.issued)
            })
            .map(|(id, _)| id.clone())
            .collect();
        for id in closed {
            let Some(stream) = inner.streams.remove(&id) else { continue };
            let event = Revoked { reason: "revoked".into() };
            let _ = stream
                .tx
                .send(Some(format!("event: revoked\ndata: {}\n\n", serde_json::to_string(&event).unwrap_or_default())));
            let _ = stream.tx.send(None);
        }
        Ok(())
    }

    pub(crate) fn stream(
        &self,
        principal: &Principal,
        stream: Uuid,
        watches: bool,
    ) -> ApiResult<broadcast::Receiver<Option<String>>> {
        self.check(principal)?;
        let mut inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let key = (principal.user.public_key.clone(), stream);
        let (tx, rx) = broadcast::channel(32);
        if let Some(old) = inner.streams.insert(
            key,
            Stream {
                owner: principal.role_id(),
                watches,
                name: principal.user.id.clone(),
                device: principal.device,
                role: principal.role,
                issued: principal.user.issued_at,
                tx,
            },
        ) {
            let _ = old.tx.send(None);
        }

        Ok(rx)
    }

    fn persist(&self, inner: &Revocations) -> Result<()> {
        let record = Record {
            epoch: inner.epoch,
            restore_epoch: inner.restore_epoch,
            keys: inner.keys.clone(),
            targets: inner.targets.clone(),
            roles: inner.roles.clone(),
            idempotency: inner.idempotency.clone(),
            answers: inner.answers.clone(),
            responses: inner.responses.clone(),
            cursor_key: inner.cursor_key.clone(),
        };
        let bytes = serde_json::to_vec(&record).context("encoding service revocations")?;
        let tmp = self.path.with_extension(format!("{}.tmp", Uuid::new_v4()));
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp)
            .with_context(|| format!("creating {}", tmp.display()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
        }
        let written = (|| -> Result<()> {
            file.write_all(&bytes)?;
            file.sync_all()?;
            std::fs::rename(&tmp, &self.path).with_context(|| format!("replacing {}", self.path.display()))?;
            #[cfg(unix)]
            if let Some(parent) = self.path.parent() {
                std::fs::File::open(parent)?.sync_all()?;
            }
            Ok(())
        })();
        if written.is_err() {
            let _ = std::fs::remove_file(&tmp);
        }
        written
    }
}

impl Revocations {
    fn check(&self, principal: &Principal) -> ApiResult<()> {
        if self.keys.get(&principal.user.public_key).is_some_and(|at| key_revoked(principal.user.issued_at, *at))
            || self.targets.iter().any(|target| {
                target.matches(&principal.user.public_key, &principal.user.id, principal.device, principal.role)
            })
        {
            return Err(failure(ErrorCode::Revoked));
        }
        Ok(())
    }
}

fn key_revoked(issued: Option<u64>, revoked_at: u64) -> bool {
    issued.is_none_or(|issued| issued <= revoked_at)
}

fn matches_report(
    report: &DeviceRevocation,
    key: &str,
    name: &UserId,
    device: Option<ants_proto::DeviceId>,
    role: ants_proto::api::Role,
    issued: Option<u64>,
) -> bool {
    match Target::from(report) {
        Some(target) => target.matches(key, name, device, role),
        None => key == report.key && key_revoked(issued, report.revoked_at),
    }
}

fn role_name(role: ants_proto::api::Role) -> String {
    match role {
        ants_proto::api::Role::AssistantOf => "assistant_of".into(),
        ants_proto::api::Role::DirectoryReader => "directory_reader".into(),
        _ => format!("{role:?}").to_ascii_lowercase(),
    }
}
