//! Human device presence held by open SSE streams.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use ants_daemon::bus::relayed::GuardedKv as _;
use ants_proto::api::{ErrorCode, Event};
use ants_proto::{DeviceId, Following, PRESENCE_BUCKET, Presence, UserId};
use anyhow::{Context as _, Result};
use async_nats::jetstream::{self, kv};
use futures::{StreamExt as _, stream::BoxStream};

use crate::{ApiResult, failure, listener_auth::Principal};

pub(crate) fn following(path: &str, principal: &Principal) -> ApiResult<Vec<Following>> {
    let mut following = Vec::new();
    for value in crate::query(path, "following") {
        let value = match crate::decode(value).as_str() {
            "inbox" => Following::Inbox,
            "approvals" => Following::Approvals,
            _ => return Err(failure(ErrorCode::InvalidRequest)),
        };
        if following.contains(&value) {
            return Err(failure(ErrorCode::InvalidRequest));
        }
        following.push(value);
    }
    if !following.is_empty()
        && (principal.device.is_none()
            || !matches!(
                principal.role,
                ants_proto::api::Role::Human | ants_proto::api::Role::Admin | ants_proto::api::Role::Web
            ))
    {
        return Err(failure(ErrorCode::Forbidden));
    }
    Ok(following)
}

type Key = (UserId, DeviceId, Following);

#[derive(Default)]
pub(crate) struct Registry {
    entries: Mutex<HashMap<Key, Weak<Entry>>>,
}

struct Entry {
    presence: Mutex<Presence>,
    kv: Mutex<Option<kv::Store>>,
    members: AtomicUsize,
    running: AtomicBool,
    gate: tokio::sync::Mutex<()>,
}

pub(crate) struct Lease(Option<Arc<Entry>>);

impl Lease {
    fn last(mut self) -> Option<Arc<Entry>> {
        let entry = self.0.take()?;
        (entry.members.fetch_sub(1, Ordering::SeqCst) == 1).then_some(entry)
    }
}

pub(crate) async fn release(leases: Vec<Lease>) {
    for lease in leases {
        if let Some(entry) = lease.last() {
            entry.clear().await;
        }
    }
}

impl crate::state::Colony {
    pub(crate) async fn follow(
        &self,
        js: Option<&jetstream::Context>,
        principal: &Principal,
        stream: uuid::Uuid,
        opened: std::time::Instant,
        following: Vec<Following>,
    ) -> ApiResult<Vec<Lease>> {
        if following.is_empty() {
            return Ok(Vec::new());
        }
        let mut leases = Vec::new();
        for what in following {
            let result = match (js, self.check(principal)) {
                (Some(js), Ok(())) => self.presence.acquire(js, principal, what, ants_proto::PRESENCE_HEARTBEAT).await,
                (None, _) => Err(failure(ErrorCode::Unavailable)),
                (_, Err(error)) => Err(error),
            };
            match result {
                Ok(lease) => leases.push(lease),
                Err(error) => {
                    self.close_stream(principal, stream, opened);
                    release(leases).await;
                    return Err(error);
                }
            }
        }
        Ok(leases)
    }
}

impl Registry {
    pub(crate) async fn acquire(
        &self,
        js: &jetstream::Context,
        principal: &Principal,
        following: Following,
        heartbeat: Duration,
    ) -> ApiResult<Lease> {
        let Some(device) = principal.device else { return Err(failure(ErrorCode::Forbidden)) };
        let key = (principal.user.id.clone(), device, following);
        let entry = {
            let mut entries = self.entries.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            entries.retain(|_, entry| entry.strong_count() != 0);
            let entry = match entries.get(&key).and_then(Weak::upgrade) {
                Some(entry) => entry,
                None => {
                    let entry = Arc::new(Entry {
                        presence: Mutex::new(Presence::new(key.0.clone(), key.1, key.2)),
                        kv: Mutex::new(None),
                        members: AtomicUsize::new(0),
                        running: AtomicBool::new(false),
                        gate: tokio::sync::Mutex::new(()),
                    });
                    entries.insert(key, Arc::downgrade(&entry));
                    entry
                }
            };
            if entry.members.fetch_add(1, Ordering::SeqCst) == 0 {
                entry.presence.lock().unwrap_or_else(std::sync::PoisonError::into_inner).since = chrono::Utc::now();
            }
            entry
        };
        let lease = Lease(Some(entry.clone()));
        let kv = bucket(js).await.map_err(unavailable)?;
        *entry.kv.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(kv.clone());
        if let Err(error) = entry.put(&kv).await {
            if let Some(entry) = lease.last() {
                entry.clear().await;
            }
            return Err(unavailable(error));
        }
        if !entry.running.swap(true, Ordering::SeqCst) {
            tokio::spawn(heartbeat_entry(entry, js.clone(), kv, heartbeat));
        }
        Ok(lease)
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        if let Some(entry) = self.0.take().filter(|entry| entry.members.fetch_sub(1, Ordering::SeqCst) == 1) {
            if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                runtime.spawn(async move { entry.clear().await });
            } else {
                tracing::warn!("no runtime to delete SSE device presence");
            }
        }
    }
}

async fn bucket(js: &jetstream::Context) -> Result<kv::Store> {
    js.get_key_value(PRESENCE_BUCKET).await.context("opening SSE device presence")
}

impl Entry {
    async fn clear(&self) {
        let _gate = self.gate.lock().await;
        let kv = self.kv.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone();
        if self.members.load(Ordering::SeqCst) != 0 {
            return;
        }
        if let Some(kv) = kv {
            let key = self.key();
            let result = async {
                let Some(current) = kv.guarded_entry(&key).await? else { return Ok(()) };
                let matches = current.operation == kv::Operation::Put
                    && serde_json::from_slice::<Presence>(&current.value).ok().as_ref()
                        == Some(&*self.presence.lock().unwrap_or_else(std::sync::PoisonError::into_inner));
                if matches && self.members.load(Ordering::SeqCst) == 0 {
                    kv.delete(&key).await?;
                }
                Ok::<_, anyhow::Error>(())
            }
            .await;
            if let Err(error) = result {
                tracing::warn!(%error, "deleting SSE device presence");
            }
        }
    }

    fn key(&self) -> String {
        self.presence.lock().unwrap_or_else(std::sync::PoisonError::into_inner).key()
    }

    async fn put(&self, kv: &kv::Store) -> Result<()> {
        let _gate = self.gate.lock().await;
        if self.members.load(Ordering::SeqCst) == 0 {
            return Ok(());
        }
        let (key, value) = {
            let presence = self.presence.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            (presence.key(), serde_json::to_vec(&*presence)?)
        };
        kv.put(key, value.into()).await?;
        Ok(())
    }
}

async fn heartbeat_entry(entry: Arc<Entry>, js: jetstream::Context, kv: kv::Store, heartbeat: Duration) {
    let mut tick = tokio::time::interval(heartbeat);
    tick.tick().await;
    loop {
        tick.tick().await;
        if entry.members.load(Ordering::SeqCst) == 0 {
            entry.running.store(false, Ordering::SeqCst);
            if entry.members.load(Ordering::SeqCst) == 0 {
                return;
            }
            if entry.running.swap(true, Ordering::SeqCst) {
                return;
            }
        }
        if let Err(error) = entry.put(&kv).await {
            tracing::warn!(%error, "renewing SSE device presence");
            match bucket(&js).await {
                Ok(kv) => {
                    if let Err(error) = entry.put(&kv).await {
                        tracing::warn!(%error, "restoring SSE device presence");
                    }
                }
                Err(error) => tracing::warn!(%error, "restoring the SSE device presence bucket"),
            }
        }
    }
}

fn unavailable(error: impl std::fmt::Display) -> Box<ants_proto::api::Problem> {
    tracing::error!(%error, "writing SSE device presence");
    failure(ErrorCode::Unavailable)
}

pub(crate) async fn watch(js: &jetstream::Context) -> Result<BoxStream<'static, super::Notice>> {
    let kv = bucket(js).await?;
    let entries = kv.guarded_watch_with_history(">").await?;
    Ok(entries
        .filter_map(|entry| async move {
            let entry = match entry {
                Ok(entry) => entry,
                Err(error) => return Some(super::Notice::Failed(error.to_string())),
            };
            if entry.operation != kv::Operation::Put {
                return None;
            }
            let presence = serde_json::from_slice::<Presence>(&entry.value).ok()?;
            if presence.key() != entry.key {
                return None;
            }
            Event::Presence(presence).frame(None).ok().map(super::Notice::Frame)
        })
        .boxed())
}
