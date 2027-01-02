//! Per-colony revocation epochs, replay guards and stream fences.

use std::collections::{HashMap, HashSet, VecDeque};
use std::io::Write as _;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use ants_proto::api::{Change, ChangeOp, EntityKind, ErrorCode, Revoked, Scope};
use ants_proto::{DeviceRevocation, UserId};
use anyhow::{Context as _, Result};
use ring::rand::{SecureRandom as _, SystemRandom};
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, broadcast};
use uuid::Uuid;

use crate::config::{Config, account_key};
use crate::events::Metrics;
use crate::listener_auth::Principal;
use crate::{ApiResult, failure};

type Streams = HashMap<(String, Uuid), Stream>;

#[cfg(test)]
type BoardGate = (&'static str, tokio::sync::oneshot::Sender<()>, tokio::sync::oneshot::Receiver<()>);

pub(crate) struct State {
    pub listen: SocketAddr,
    pub origins: HashSet<String>,
    pub colonies: HashMap<String, Arc<Colony>>,
    pub bus: Option<Bus>,
    pub keeper: OnceLock<Arc<ants_daemon::tasks::keeper::Keeper>>,
    pub js: std::sync::OnceLock<async_nats::jetstream::Context>,
    pub cursor: ants_proto::api::CursorCodec,
    pub server: String,
    pub replay_window: Duration,
    pub metrics: Arc<Metrics>,
    pub metrics_listen: Option<SocketAddr>,
    #[cfg(test)]
    board_gate: Mutex<Option<BoardGate>>,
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
        self.connection().await.map(|(_, js)| js)
    }

    pub async fn connection(&self) -> Result<&(async_nats::Client, async_nats::jetstream::Context)> {
        self.connection
            .get_or_try_init(|| async {
                ants_daemon::bus::connect_for_account(
                    &self.url,
                    &self.creds,
                    self.js_domain.as_ref(),
                    &UserId::server(),
                    "ants-server",
                    &self.colony,
                )
                .await
            })
            .await
    }

    pub async fn client(&self) -> Result<&async_nats::Client> {
        self.connect().await?;
        self.connection.get().map(|(client, _)| client).context("bus client was not connected")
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
        let cursor_path = state_dir.join("cursor.json");
        std::fs::create_dir_all(&state_dir).with_context(|| format!("creating {}", state_dir.display()))?;
        let cursor: CursorRecord = match std::fs::read(&cursor_path) {
            Ok(bytes) => {
                serde_json::from_slice(&bytes).with_context(|| format!("reading {}", cursor_path.display()))?
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let mut key = [0; 32];
                SystemRandom::new().fill(&mut key).map_err(|_| anyhow::anyhow!("generating SSE cursor key"))?;
                let record = CursorRecord { server: Uuid::new_v4().to_string(), keys: vec![key.to_vec()] };
                let tmp = state_dir.join(format!("cursor-{}.tmp", Uuid::new_v4()));
                let mut file = std::fs::OpenOptions::new().write(true).create_new(true).open(&tmp)?;
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt as _;
                    file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
                }
                let result = (|| -> Result<()> {
                    file.write_all(&serde_json::to_vec(&record)?)?;
                    file.sync_all()?;
                    std::fs::rename(&tmp, &cursor_path)?;
                    #[cfg(unix)]
                    if let Some(parent) = cursor_path.parent() {
                        std::fs::File::open(parent)?.sync_all()?;
                    }
                    Ok(())
                })();
                if result.is_err() {
                    let _ = std::fs::remove_file(&tmp);
                }
                result?;
                record
            }
            Err(error) => return Err(error).with_context(|| format!("reading {}", cursor_path.display())),
        };
        let key_slices = cursor.keys.iter().map(Vec::as_slice).collect::<Vec<_>>();
        let codec = ants_proto::api::CursorCodec::new(&key_slices).context("invalid SSE cursor keys")?;
        let colonies = keys
            .into_iter()
            .map(|key| Ok((key.clone(), Arc::new(Colony::new(key, &state_dir)?))))
            .collect::<Result<_>>()?;
        Ok(Self {
            listen: config.listen.context("[server] listen")?,
            origins: config.allowed_origins.into_iter().collect(),
            colonies,
            bus,
            keeper: OnceLock::new(),
            js: std::sync::OnceLock::new(),
            cursor: codec,
            server: cursor.server,
            replay_window: config
                .replay_window
                .as_deref()
                .map(crate::config::parse_window)
                .transpose()?
                .unwrap_or(ants_proto::api::REPLAY_WINDOW),
            metrics: Arc::new(Metrics::default()),
            metrics_listen: config.metrics,
            #[cfg(test)]
            board_gate: Mutex::new(None),
        })
    }

    #[cfg(test)]
    pub(crate) fn set_board_gate(
        &self,
        stage: &'static str,
    ) -> (tokio::sync::oneshot::Receiver<()>, tokio::sync::oneshot::Sender<()>) {
        let (reached, reached_rx) = tokio::sync::oneshot::channel();
        let (proceed, proceed_rx) = tokio::sync::oneshot::channel();
        let old = self.board_gate.lock().unwrap().replace((stage, reached, proceed_rx));
        assert!(old.is_none());
        (reached_rx, proceed)
    }

    #[cfg(test)]
    pub(crate) async fn board_gate(&self, stage: &'static str) {
        let gate = {
            let mut held = self.board_gate.lock().unwrap();
            if held.as_ref().is_some_and(|(waiting, _, _)| *waiting == stage) { held.take() } else { None }
        };
        if let Some((_, reached, proceed)) = gate {
            reached.send(()).unwrap();
            proceed.await.unwrap();
        }
    }
}

#[derive(Serialize, Deserialize)]
struct CursorRecord {
    server: String,
    keys: Vec<Vec<u8>>,
}

struct Revocations {
    epoch: u64,
    keys: HashMap<String, u64>,
    targets: HashSet<Target>,
    roles: HashMap<String, RoleRecord>,
    nonces: HashMap<String, Instant>,
    streams: Streams,
    idempotency: HashMap<Uuid, (String, Vec<u8>)>,
    answers: HashMap<Uuid, u64>,
    reports: std::collections::BTreeMap<u64, DeviceRevocation>,
    rates: HashMap<String, (Instant, u32)>,
    restore_epoch: u64,
    responses: HashMap<Uuid, ResponseRecord>,
    cursor_key: Vec<u8>,
    home: HashMap<String, (u64, u64, chrono::DateTime<chrono::Utc>)>,
    trail_answers: HashMap<Uuid, (String, String, Vec<u8>, serde_json::Value)>,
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
    key: String,
    watches: bool,
    name: UserId,
    device: Option<ants_proto::DeviceId>,
    role: ants_proto::api::Role,
    issued: Option<u64>,
    tx: StreamSender,
    opened: Instant,
}

#[derive(Clone)]
struct StreamSender(Arc<StreamQueue>);

struct StreamQueue {
    frames: Mutex<Frames>,
    changed: Arc<Notify>,
}

struct Frames {
    pending: VecDeque<Option<String>>,
    closed: bool,
    terminal: Option<String>,
}

#[derive(Clone)]
pub(crate) struct Receiver(Arc<ReceiverHandle>);

struct ReceiverHandle {
    sender: StreamSender,
    cleanup: Option<StreamCleanup>,
}

struct StreamCleanup {
    colony: std::sync::Weak<Mutex<Revocations>>,
    key: (String, Uuid),
    opened: Instant,
}

impl StreamSender {
    fn new() -> (Self, Receiver) {
        let sender = Self(Arc::new(StreamQueue {
            frames: Mutex::new(Frames { pending: VecDeque::new(), closed: false, terminal: None }),
            changed: Arc::new(Notify::new()),
        }));
        let receiver = Receiver(Arc::new(ReceiverHandle { sender: sender.clone(), cleanup: None }));
        (sender, receiver)
    }

    fn send(&self, frame: String) {
        let mut frames = self.0.frames.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if frames.closed {
            return;
        }
        if frames.pending.len() >= 32 {
            if frames
                .pending
                .front()
                .and_then(Option::as_ref)
                .is_some_and(|frame| frame.starts_with("event: resync_required"))
            {
                frames.pending.remove(1);
            } else {
                frames.pending.pop_front();
                let event = ants_proto::api::ResyncRequired {
                    scope: Scope::new("revocations").expect("constant scope"),
                    reason: ants_proto::api::ResyncReason::SlowConsumer,
                };
                frames.pending.push_front(Some(format!(
                    "event: resync_required\ndata: {}\n\n",
                    serde_json::to_string(&event).expect("resync event serializes")
                )));
                frames.pending.truncate(31);
            }
        }
        frames.pending.push_back(Some(frame));
        self.0.changed.notify_one();
    }

    fn close(&self, frame: Option<String>) {
        let mut frames = self.0.frames.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if frames.closed {
            return;
        }
        frames.pending.clear();
        if frame.as_deref().is_some_and(|frame| frame.starts_with("event: revoked\n")) {
            frames.terminal = frame.clone();
        }
        frames.pending.extend(frame.map(Some));
        frames.pending.push_back(None);
        frames.closed = true;
        self.0.changed.notify_one();
    }
}

impl Receiver {
    pub(crate) fn terminal(&self) -> impl Fn() -> Option<String> + Send + Sync + 'static {
        let sender = self.0.sender.clone();
        move || {
            let frames = sender.0.frames.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            frames.terminal.clone()
        }
    }

    pub(crate) async fn closed(&self) {
        let sender = &self.0.sender.0;
        loop {
            let changed = sender.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if sender.frames.lock().unwrap_or_else(std::sync::PoisonError::into_inner).closed {
                return;
            }
            changed.await;
        }
    }

    pub(crate) async fn recv(&mut self) -> Result<Option<String>, broadcast::error::RecvError> {
        loop {
            let changed = self.0.sender.0.changed.clone().notified_owned();
            tokio::pin!(changed);
            changed.as_mut().enable();
            match self.try_recv() {
                Err(broadcast::error::TryRecvError::Empty) => changed.await,
                result => return result.map_err(|_| broadcast::error::RecvError::Closed),
            }
        }
    }

    pub(crate) fn try_recv(&mut self) -> Result<Option<String>, broadcast::error::TryRecvError> {
        let mut frames = self.0.sender.0.frames.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        frames.pending.pop_front().ok_or(if frames.closed {
            broadcast::error::TryRecvError::Closed
        } else {
            broadcast::error::TryRecvError::Empty
        })
    }
}

impl Drop for ReceiverHandle {
    fn drop(&mut self) {
        if let Some(cleanup) = &self.cleanup
            && let Some(colony) = cleanup.colony.upgrade()
        {
            let mut inner = colony.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            if inner.streams.get(&cleanup.key).is_some_and(|stream| stream.opened == cleanup.opened) {
                inner.streams.remove(&cleanup.key);
            }
        }
    }
}

#[derive(Serialize, Deserialize)]
struct Record {
    epoch: u64,
    keys: HashMap<String, u64>,
    targets: HashSet<Target>,
    roles: HashMap<String, RoleRecord>,
    idempotency: HashMap<Uuid, (String, Vec<u8>)>,
    #[serde(default)]
    answers: HashMap<Uuid, u64>,
    #[serde(default)]
    reports: std::collections::BTreeMap<u64, DeviceRevocation>,
    #[serde(default)]
    restore_epoch: u64,
    #[serde(default)]
    responses: HashMap<Uuid, ResponseRecord>,
    #[serde(default)]
    cursor_key: Vec<u8>,
    #[serde(default)]
    trail_answers: HashMap<Uuid, (String, String, Vec<u8>, serde_json::Value)>,
}

#[derive(Clone, Serialize, Deserialize)]
struct RoleRecord {
    issued: u64,
    role: ants_proto::api::Role,
}

pub struct Colony {
    pub(crate) key: String,
    pub(crate) trail_cursor_key: Vec<u8>,
    pub(crate) presence: crate::events::presence::Registry,
    inner: Arc<Mutex<Revocations>>,
    path: PathBuf,
    inflight: Mutex<HashMap<Uuid, std::sync::Weak<tokio::sync::Mutex<()>>>>,
    homes: Mutex<HashMap<UserId, std::sync::Weak<tokio::sync::Mutex<()>>>>,
    home_watches: Mutex<HashMap<UserId, std::sync::Weak<crate::messaging::HomeWatch>>>,
    #[cfg(test)]
    home_scans: Mutex<HashMap<UserId, Arc<std::sync::atomic::AtomicUsize>>>,
    #[cfg(test)]
    home_lookup_failures: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    home_history_reads: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    home_pass_hook: std::sync::Mutex<Option<(Arc<Notify>, Arc<Notify>)>>,
}

impl Colony {
    fn new(key: String, dir: &Path) -> Result<Self> {
        std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
        let path = dir.join(format!("{key}.json"));
        let cursor_path = dir.join(format!("{key}.cursor"));
        let cursor_key = match std::fs::read(&cursor_path) {
            Ok(key) if key.len() == 32 => key,
            Ok(_) => anyhow::bail!("invalid cursor key {}", cursor_path.display()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let key: Vec<_> = [Uuid::new_v4().as_bytes().to_vec(), Uuid::new_v4().as_bytes().to_vec()].concat();
                let mut file = std::fs::OpenOptions::new().write(true).create_new(true).open(&cursor_path)?;
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt as _;
                    file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
                }
                file.write_all(&key)?;
                file.sync_all()?;
                key
            }
            Err(error) => return Err(error).with_context(|| format!("reading {}", cursor_path.display())),
        };
        let record = match std::fs::read(&path) {
            Ok(bytes) => {
                serde_json::from_slice::<Record>(&bytes).with_context(|| format!("reading {}", path.display()))?
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Record {
                epoch: 0,
                keys: HashMap::new(),
                targets: HashSet::new(),
                roles: HashMap::new(),
                idempotency: HashMap::new(),
                answers: HashMap::new(),
                reports: Default::default(),
                restore_epoch: 0,
                responses: HashMap::new(),
                cursor_key: Vec::new(),
                trail_answers: HashMap::new(),
            },
            Err(error) => return Err(error).with_context(|| format!("reading {}", path.display())),
        };
        let colony = Self {
            key,
            trail_cursor_key: cursor_key,
            presence: crate::events::presence::Registry::default(),
            inner: Arc::new(Mutex::new(Revocations {
                epoch: record.epoch,
                keys: record.keys,
                targets: record.targets,
                roles: record.roles,
                nonces: HashMap::new(),
                streams: HashMap::new(),
                idempotency: record.idempotency,
                answers: record.answers,
                reports: record.reports,
                rates: HashMap::new(),
                restore_epoch: record.restore_epoch,
                responses: record.responses,
                cursor_key: record.cursor_key,
                home: HashMap::new(),
                trail_answers: record.trail_answers,
            })),
            path,
            inflight: Mutex::new(HashMap::new()),
            homes: Mutex::new(HashMap::new()),
            home_watches: Mutex::new(HashMap::new()),
            #[cfg(test)]
            home_scans: Mutex::new(HashMap::new()),
            #[cfg(test)]
            home_lookup_failures: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            home_history_reads: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            home_pass_hook: std::sync::Mutex::new(None),
        };
        Ok(colony)
    }

    pub fn epoch(&self) -> u64 {
        self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner).epoch
    }

    pub(crate) fn key_revoked(&self, key: &str, issued: Option<i64>) -> bool {
        let inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        inner.keys.get(key).is_some_and(|at| key_revoked(issued.and_then(|at| u64::try_from(at).ok()), *at))
    }

    pub(crate) fn stream_epoch(&self) -> u64 {
        self.restore_epoch()
    }

    pub(crate) fn reports(&self) -> Vec<(u64, DeviceRevocation)> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .reports
            .iter()
            .map(|(seq, report)| (*seq, report.clone()))
            .collect()
    }

    pub(crate) fn restore(&self) -> Result<()> {
        let mut inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        inner.restore_epoch += 1;
        if let Err(error) = self.persist(&inner) {
            inner.restore_epoch -= 1;
            return Err(error);
        }
        self.invalidate_homes();
        Ok(())
    }

    pub(crate) fn close_stream(&self, principal: &Principal, id: Uuid, opened: Instant) {
        let mut inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let key = (principal.role_id(), id);
        if inner.streams.get(&key).is_some_and(|stream| stream.opened == opened) {
            inner.streams.remove(&key);
        }
    }

    #[cfg(test)]
    pub(crate) fn stream_count(&self, principal: &Principal) -> usize {
        let inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        inner.streams.keys().filter(|(id, _)| id == &principal.role_id()).count()
    }

    #[cfg(test)]
    pub(crate) fn has_stream(&self, principal: &Principal, stream: Uuid) -> bool {
        let inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        inner.streams.contains_key(&(principal.role_id(), stream))
    }

    pub(crate) fn restore_epoch(&self) -> u64 {
        self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner).restore_epoch
    }

    pub(crate) fn inflight(&self, id: Uuid) -> Arc<tokio::sync::Mutex<()>> {
        let mut inflight = self.inflight.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(held) = inflight.get(&id).and_then(std::sync::Weak::upgrade) {
            return held;
        }
        inflight.retain(|_, held| held.strong_count() != 0);
        let held = Arc::new(tokio::sync::Mutex::new(()));
        inflight.insert(id, Arc::downgrade(&held));
        held
    }

    pub(crate) fn home_guard(&self, human: &UserId) -> Arc<tokio::sync::Mutex<()>> {
        let mut guards = self.homes.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(held) = guards.get(human).and_then(std::sync::Weak::upgrade) {
            return held;
        }
        guards.retain(|_, held| held.strong_count() != 0);
        let held = Arc::new(tokio::sync::Mutex::new(()));
        guards.insert(human.clone(), Arc::downgrade(&held));
        held
    }

    pub(crate) fn home_watch(
        self: &Arc<Self>,
        js: &async_nats::jetstream::Context,
        domain: Option<&ants_proto::JsDomain>,
        human: &UserId,
    ) -> Arc<crate::messaging::HomeWatch> {
        let mut watches = self.home_watches.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(held) = watches.get(human).and_then(std::sync::Weak::upgrade).filter(|held| !held.ended()) {
            return held;
        }
        watches.retain(|_, held| held.strong_count() != 0);
        let held = Arc::new(crate::messaging::HomeWatch::new());
        watches.insert(human.clone(), Arc::downgrade(&held));
        #[cfg(test)]
        self.home_scans
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(human.clone(), held.scans.clone());
        crate::messaging::watch_home(Arc::downgrade(self), js.clone(), domain.cloned(), human.clone(), &held);
        held
    }

    #[cfg(test)]
    pub(crate) fn home_scans(&self, human: &UserId) -> usize {
        self.home_scans
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(human)
            .map_or(0, |scans| scans.load(std::sync::atomic::Ordering::SeqCst))
    }

    #[cfg(test)]
    pub(crate) fn fail_home_lookups(&self, count: usize) {
        self.home_lookup_failures.store(count, std::sync::atomic::Ordering::SeqCst);
    }

    #[cfg(test)]
    pub(crate) fn home_lookup_failure(&self) -> bool {
        self.home_lookup_failures
            .try_update(std::sync::atomic::Ordering::SeqCst, std::sync::atomic::Ordering::SeqCst, |count| {
                count.checked_sub(1)
            })
            .is_ok()
    }

    #[cfg(test)]
    pub(crate) fn home_history_read(&self) {
        self.home_history_reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }

    #[cfg(test)]
    pub(crate) fn home_history_reads(&self) -> usize {
        self.home_history_reads.load(std::sync::atomic::Ordering::SeqCst)
    }

    #[cfg(test)]
    pub(crate) fn home_pass_hook(&self) -> (Arc<Notify>, Arc<Notify>) {
        let hook = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        *self.home_pass_hook.lock().unwrap() = Some(hook.clone());
        hook
    }

    #[cfg(test)]
    pub(crate) async fn home_after_pass(&self) {
        let hook = self.home_pass_hook.lock().unwrap().take();
        if let Some((ready, resume)) = hook {
            ready.notify_one();
            resume.notified().await;
        }
    }

    pub(crate) fn home_watcher(&self, human: &UserId) -> Option<Arc<crate::messaging::HomeWatch>> {
        self.home_watches
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(human)?
            .upgrade()
            .filter(|held| !held.ended())
    }

    fn invalidate_homes(&self) {
        let watches = self.home_watches.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        for watch in watches.values().filter_map(std::sync::Weak::upgrade) {
            watch.wake();
        }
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

    pub(crate) fn cursor_codec(
        &self,
    ) -> std::result::Result<ants_proto::api::CursorCodec, ants_proto::api::CursorError> {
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
                    stream.tx.close(Some(format!(
                        "event: revoked\ndata: {}\n\n",
                        serde_json::to_string(&Revoked { reason: "role_changed".into() })
                            .expect("revoked event serializes")
                    )));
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
        let prior = inner.idempotency.insert(id, (principal.user.public_key.clone(), request.to_vec()));
        let epoch = inner.epoch;
        let answer = inner.answers.insert(id, epoch);
        let previous = inner.responses.insert(id, stored);
        if let Err(error) = self.persist(&inner) {
            if let Some(prior) = prior {
                inner.idempotency.insert(id, prior);
            } else {
                inner.idempotency.remove(&id);
            }
            if let Some(answer) = answer {
                inner.answers.insert(id, answer);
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

    pub(crate) fn remember_idempotency(&self, principal: &Principal, id: Uuid, body: &[u8]) -> Result<()> {
        let mut inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if inner.idempotency.contains_key(&id) {
            return Ok(());
        }
        inner.idempotency.insert(id, (principal.user.public_key.clone(), body.to_vec()));
        let epoch = inner.epoch;
        inner.answers.insert(id, epoch);
        if let Err(error) = self.persist(&inner) {
            inner.idempotency.remove(&id);
            inner.answers.remove(&id);
            return Err(error);
        }
        Ok(())
    }

    pub(crate) fn trail_answer(
        &self,
        id: Uuid,
        principal: &Principal,
        path: &str,
        body: &[u8],
    ) -> ApiResult<Option<serde_json::Value>> {
        let inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        match inner.trail_answers.get(&id) {
            Some((key, prior_path, prior, value))
                if key == &principal.user.public_key && prior_path == path && prior == body =>
            {
                Ok(Some(value.clone()))
            }
            Some(_) => Err(failure(ErrorCode::IdempotencyConflict)),
            None => Ok(None),
        }
    }

    pub(crate) fn remember_trail(
        &self,
        id: Uuid,
        principal: &Principal,
        path: &str,
        body: &[u8],
        value: serde_json::Value,
    ) -> Result<()> {
        let mut inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if inner.trail_answers.contains_key(&id) {
            return Ok(());
        }
        inner.trail_answers.insert(id, (principal.user.public_key.clone(), path.to_owned(), body.to_vec(), value));
        if let Err(error) = self.persist(&inner) {
            inner.trail_answers.remove(&id);
            return Err(error);
        }
        Ok(())
    }

    pub(crate) fn pending_order(&self, principal: &str, id: &Uuid) -> Option<ants_proto::AdminOutcome> {
        let inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let (key, _) = inner.idempotency.get(id)?;
        if key != principal {
            return None;
        }
        let cached = inner.responses.get(id)?;
        let outcome = serde_json::from_slice::<ants_proto::AdminOutcome>(&cached.body).ok()?;
        (outcome.id == *id && outcome.state == ants_proto::OrderState::Pending).then_some(outcome)
    }

    pub(crate) fn order_source(&self, id: &Uuid) -> Option<ants_proto::Machine> {
        let inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let cached = inner.responses.get(id)?;
        let outcome = serde_json::from_slice::<ants_proto::AdminOutcome>(&cached.body).ok()?;
        (outcome.id == *id && matches!(&outcome.op, Some(ants_proto::AdminOp::Move { .. }))).then_some(outcome.machine)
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
        let epoch = inner.epoch;
        inner.reports.insert(epoch, revocation.clone());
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
            inner.reports.remove(&epoch);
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
        for stream in inner.streams.values() {
            if stream.watches
                && !matches_report(&revocation, &stream.key, &stream.name, stream.device, stream.role, stream.issued)
            {
                stream.tx.send(data.clone());
            }
        }
        let closed: Vec<_> = inner
            .streams
            .iter()
            .filter(|(_, stream)| {
                matches_report(&revocation, &stream.key, &stream.name, stream.device, stream.role, stream.issued)
            })
            .map(|(id, _)| id.clone())
            .collect();
        for id in closed {
            let Some(stream) = inner.streams.remove(&id) else { continue };
            let event = Revoked { reason: "revoked".into() };
            let frame = format!("event: revoked\ndata: {}\n\n", serde_json::to_string(&event).unwrap_or_default());
            stream.tx.close(Some(frame));
        }
        self.invalidate_homes();
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn stream(&self, principal: &Principal, stream: Uuid, watches: bool) -> ApiResult<Receiver> {
        self.register(principal, stream, watches, false).map(|(rx, _)| rx)
    }

    pub(crate) fn open_stream(
        &self,
        principal: &Principal,
        stream: Uuid,
        watches: bool,
    ) -> ApiResult<(Receiver, Instant)> {
        self.register(principal, stream, watches, true)
    }

    fn register(
        &self,
        principal: &Principal,
        stream: Uuid,
        watches: bool,
        grace: bool,
    ) -> ApiResult<(Receiver, Instant)> {
        self.check(principal)?;
        let mut inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let owner = principal.role_id();
        let key = (owner.clone(), stream);
        let now = Instant::now();
        if grace {
            let (last, tokens) = inner.rates.entry(owner.clone()).or_insert((now, 10));
            let refill = u32::try_from(now.duration_since(*last).as_secs()).unwrap_or(u32::MAX);
            if refill > 0 {
                *tokens = (*tokens + refill).min(10);
                *last += Duration::from_secs(u64::from(refill));
            }
            if *tokens == 0 {
                return Err(failure(ErrorCode::RateLimited));
            }
            *tokens -= 1;
        }
        let (tx, _) = StreamSender::new();
        let rx = Receiver(Arc::new(ReceiverHandle {
            sender: tx.clone(),
            cleanup: Some(StreamCleanup { colony: Arc::downgrade(&self.inner), key: key.clone(), opened: now }),
        }));
        let oldest = inner
            .streams
            .iter()
            .filter(|((id, _), _)| id == &owner)
            .min_by_key(|(_, stream)| stream.opened)
            .map(|(key, _)| key.clone());
        if inner.streams.keys().filter(|(id, _)| id == &owner).count() >= ants_proto::api::MAX_STREAMS
            && !inner.streams.contains_key(&key)
            && let Some(oldest) = oldest
            && let Some(old) = inner.streams.remove(&oldest)
        {
            old.tx.close(None);
        }
        if let Some(old) = inner.streams.insert(
            key,
            Stream {
                owner,
                key: principal.user.public_key.clone(),
                watches,
                name: principal.user.id.clone(),
                device: principal.device,
                role: principal.role,
                issued: principal.user.issued_at,
                tx,
                opened: now,
            },
        ) {
            if grace {
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    old.tx.close(None);
                });
            } else {
                old.tx.close(None);
            }
        }
        Ok((rx, now))
    }

    fn persist(&self, inner: &Revocations) -> Result<()> {
        let record = Record {
            epoch: inner.epoch,
            keys: inner.keys.clone(),
            targets: inner.targets.clone(),
            roles: inner.roles.clone(),
            idempotency: inner.idempotency.clone(),
            answers: inner.answers.clone(),
            reports: inner.reports.clone(),
            restore_epoch: inner.restore_epoch,
            responses: inner.responses.clone(),
            cursor_key: inner.cursor_key.clone(),
            trail_answers: inner.trail_answers.clone(),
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
