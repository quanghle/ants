//! Where a human reads: while `ants inbox --follow` (the inbox, and the tool requests it shows), `ants tools list
//! --follow` or `ants dash` runs, the CLI keeps its device's [`Presence`] in [`PRESENCE_BUCKET`], so `ants webhook
//! serve` pushes nothing to that device's push targets that it shows already ([`Present`]), and `ants chat` shows which
//! humans have a device following ([`Online`]). Only a human's credentials name a device, so only those keep a
//! presence. The bucket is held in memory: after a restart of nats-server, a following CLI creates it again at its
//! next heartbeat, and `ants signer` on the hub at its next beat, for web pages, whose credentials create no bucket.

use std::collections::{HashMap, HashSet};
use std::time::{Duration, SystemTime};

use ants_daemon::bus::relayed::{self, Read};
use ants_daemon::records::direct_kv::{DirectKv, Lookup};
use ants_proto::{
    DeviceId, Following, JsDomain, PRESENCE_BUCKET, PRESENCE_HEARTBEAT, PRESENCE_TTL, Presence, UserId, presence_key,
    subject,
};
use anyhow::{Context as _, Result};
use async_nats::jetstream::stream::ConsumerErrorKind;
use async_nats::jetstream::{self, ErrorCode, consumer};
use futures::StreamExt as _;
use tokio::time::Instant;

use crate::connection;

/// How long after following started the presences stored before count as had, though some expired meanwhile.
const WAIT: Duration = Duration::from_secs(5);

/// The presence bucket, created as `ants init` does when missing and the credentials allow it (a human's). This needs
/// no stream info, which a human's credentials lack for it: a bucket already there as `ants init` leaves it, its
/// rollups denied, stays as it is.
pub async fn ensure_bucket(js: &jetstream::Context) -> Result<()> {
    Box::pin(ants_daemon::hub::ensure_unseen_bucket(js, ants_daemon::hub::Object::Presence))
        .await
        .context("creating the presence bucket")
}

/// Run `work` with `device` of `human` present as following `what`: its presence is put first, renewed every
/// [`PRESENCE_HEARTBEAT`] while `work` runs and deleted once it ends. A renewal that fails creates the buckets held in
/// memory again ([`ants_daemon::hub::ensure_in_memory`]), which a restart of nats-server drops, and puts the presence
/// again. Without a device (an ant's credentials, or none), or when the presence cannot be written, `work` runs without
/// one.
pub async fn while_following<T>(
    js: &jetstream::Context,
    js_domain: Option<&JsDomain>,
    human: &UserId,
    device: Option<DeviceId>,
    what: Following,
    work: impl Future<Output = T>,
) -> T {
    following_every(PRESENCE_HEARTBEAT, js, js_domain, human, device, what, work).await
}

/// [`while_following`], renewing the presence every `heartbeat`.
async fn following_every<T>(
    heartbeat: Duration,
    js: &jetstream::Context,
    js_domain: Option<&JsDomain>,
    human: &UserId,
    device: Option<DeviceId>,
    what: Following,
    work: impl Future<Output = T>,
) -> T {
    let Some(device) = device else {
        tracing::debug!("no device: no presence kept");
        return work.await;
    };
    let kv = match open(js, js_domain).await {
        Ok(kv) => kv,
        Err(e) => {
            tracing::warn!(
                "not telling notifications that this device reads, so its push targets get what it shows: {e:#}"
            );
            return work.await;
        }
    };
    let presence = Presence::new(human.clone(), device, what);
    let (key, value) = (presence.key(), serde_json::to_vec(&presence).expect("a presence serializes"));
    let heartbeat = async {
        let mut tick = tokio::time::interval(heartbeat);
        loop {
            tick.tick().await;
            let Err(e) = kv.put(&key, value.clone()).await else { continue };
            tracing::debug!(error = format!("{e:#}"), "renewing the presence; creating the buckets held in memory");
            if let Err(e) = Box::pin(ants_daemon::hub::ensure_in_memory(js)).await {
                tracing::debug!(error = format!("{e:#}"), "creating the buckets held in memory");
            }
            if let Err(e) = kv.put(&key, value.clone()).await {
                tracing::debug!(error = format!("{e:#}"), "renewing the presence");
            }
        }
    };
    let out = tokio::select! {
        out = work => out,
        never = heartbeat => match never {},
    };
    if let Err(e) = kv.delete(&key).await {
        tracing::debug!(error = format!("{e:#}"), "deleting the presence");
    }
    out
}

async fn open(js: &jetstream::Context, js_domain: Option<&JsDomain>) -> Result<DirectKv> {
    ensure_bucket(js).await?;
    DirectKv::new(js, js_domain, PRESENCE_BUCKET).await
}

/// Which devices of a human follow what, read by direct gets with the human's credentials.
pub struct Present {
    kv: DirectKv,
}

impl Present {
    /// Naming the bucket takes no request; a missing one shows as nobody present.
    pub async fn new(js: &jetstream::Context, js_domain: Option<&JsDomain>) -> Result<Self> {
        Ok(Self { kv: DirectKv::new(js, js_domain, PRESENCE_BUCKET).await? })
    }

    /// Those of `devices` of `human` following `what` now. A device whose presence cannot be read counts as away, so
    /// a hub that does not answer costs a push too many, never one too few.
    pub async fn following(
        &self,
        human: &UserId,
        devices: impl IntoIterator<Item = DeviceId>,
        what: Following,
    ) -> HashSet<DeviceId> {
        let mut present = HashSet::new();
        for device in devices.into_iter().collect::<HashSet<_>>() {
            match self.kv.lookup(presence_key(human, &device, what)).await {
                Ok(Lookup::Value(_)) => _ = present.insert(device),
                Ok(Lookup::NoValue | Lookup::NoBucket) => {}
                Err(e) => tracing::debug!(%human, %device, error = format!("{e:#}"), "reading a presence"),
            }
        }
        present
    }
}

/// What credentials need to read every human's presence ([`Online`]): a human's and an assistant's have it, an ant's
/// not.
pub fn online_right() -> String {
    format!("$JS.API.CONSUMER.CREATE.{}", subject::kv_stream(PRESENCE_BUCKET))
}

/// The humans with a device following anything, followed through an ordered consumer from the last entry of every key
/// of the bucket on: a presence is gone once deleted, or not renewed within [`PRESENCE_TTL`], as the bucket drops it, or
/// once its key's last message is one a stream relayed ([`relayed::stored_relayed`]).
pub struct Online {
    messages: consumer::push::Ordered,
    /// When the consumer was created by the hub's clock, and here.
    created: (SystemTime, Instant),
    /// The human present under each key, and until when unless renewed.
    present: HashMap<String, (UserId, Instant)>,
    /// Whether every presence stored before is had.
    had: bool,
    told: Option<HashSet<UserId>>,
    client: async_nats::Client,
    connection: u64,
}

impl Online {
    /// None when the bucket is missing: nobody is online.
    pub async fn open(js: &jetstream::Context) -> Result<Option<Self>> {
        let client = js.client();
        let connection = connection::number(&client);
        let stream =
            js.get_stream_no_info(subject::kv_stream(PRESENCE_BUCKET)).await.context("naming the presences")?;
        let consumer = match stream
            .create_consumer(consumer::push::OrderedConfig {
                deliver_subject: client.new_inbox(),
                filter_subject: subject::kv_all(PRESENCE_BUCKET),
                deliver_policy: consumer::DeliverPolicy::LastPerSubject,
                replay_policy: consumer::ReplayPolicy::Instant,
                ..Default::default()
            })
            .await
        {
            Ok(consumer) => consumer,
            Err(e) if matches!(e.kind(), ConsumerErrorKind::JetStream(e) if e.error_code() == ErrorCode::STREAM_NOT_FOUND) =>
            {
                return Ok(None);
            }
            Err(e) => return Err(e).context("reading the presences"),
        };
        let info = consumer.cached_info();
        let (created, had) = ((info.created.into(), Instant::now()), info.num_pending == 0);
        let messages = consumer.messages().await.context("reading the presences")?;
        let present = HashMap::new();
        Ok(Some(Self { messages, created, present, had, told: None, client, connection }))
    }

    /// Whether the connection came back since: the bucket, held in memory, may be another.
    pub fn interrupted(&self) -> bool {
        connection::number(&self.client) != self.connection
    }

    /// The humans online once known, then each time they change; None once following ended. Cancel-safe.
    pub async fn next(&mut self) -> Option<HashSet<UserId>> {
        loop {
            let now = Instant::now();
            self.present.retain(|_, (_, until)| *until > now);
            self.had |= self.created.1.elapsed() >= WAIT;
            if self.had {
                let online: HashSet<UserId> = self.present.values().map(|(human, _)| human.clone()).collect();
                if self.told.as_ref() != Some(&online) {
                    self.told = Some(online.clone());
                    return Some(online);
                }
            }
            let waited = (!self.had).then(|| self.created.1 + WAIT);
            let next = self.present.values().map(|(_, until)| *until).chain(waited).min();
            let lapse = async {
                match next {
                    Some(next) => tokio::time::sleep_until(next).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                msg = self.messages.next() => match msg? {
                    Ok(msg) => self.take(&msg),
                    Err(e) => {
                        tracing::debug!("following the presences: {e}");
                        return None;
                    }
                },
                () = lapse => {}
            }
        }
    }

    fn take(&mut self, msg: &jetstream::Message) {
        let Ok(info) = msg.info() else { return };
        // One stored before is as old as the hub's clock says; one put since came at once.
        let age = self.created.0.duration_since(info.published.into()).unwrap_or_default();
        self.had |= info.pending == 0;
        let Some(key) = subject::kv_key(PRESENCE_BUCKET, &msg.subject) else { return };
        let relayed = relayed::stored_relayed(msg.headers.as_ref(), &msg.payload, Read::Consumer);
        if relayed {
            tracing::warn!(subject = %msg.subject, "skipping a presence a stream relayed");
        }
        let deleted = msg.headers.as_ref().and_then(|h| h.get("KV-Operation")).is_some_and(|op| op.as_str() != "PUT");
        match key.split('.').next().and_then(|human| human.parse().ok()) {
            Some(human) if !relayed && !deleted => {
                let until = Instant::now() + PRESENCE_TTL.saturating_sub(age);
                self.present.insert(key.to_owned(), (human, until));
            }
            _ => _ = self.present.remove(key),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use ants_proto::Role;
    use ants_test_support::user as p;

    use super::*;
    use crate::test_support::Server;

    /// The humans online now, as one starting to follow them hears.
    async fn online(js: &jetstream::Context) -> Result<HashSet<UserId>> {
        let Some(mut online) = Online::open(js).await? else { return Ok(HashSet::new()) };
        online.next().await.context("following ended")
    }

    use crate::test_support::presence::device;

    /// Runs as two devices of alice and one of bob, with their own credentials, so it also checks their permissions.
    #[tokio::test]
    async fn a_device_is_present_while_it_follows_and_every_human_sees_it() {
        let Some(server) = Server::start() else { return };
        let (alice, bob) = (p("alice"), p("bob"));
        let (laptop, laptop_id) = device(&server, &alice, "laptop").await;
        let (phone, phone_id) = device(&server, &alice, "phone").await;
        let (b_js, b_id) = device(&server, &bob, "laptop").await;
        let present = Present::new(&phone, None).await.unwrap();
        let devices = [laptop_id, phone_id];
        assert!(present.following(&alice, devices, Following::Inbox).await.is_empty(), "no bucket: nobody");
        assert!(online(&phone).await.unwrap().is_empty(), "no bucket: nobody online");

        let (seen, stop) = (tokio::sync::oneshot::channel::<()>(), tokio::sync::oneshot::channel::<()>());
        let (seen_tx, seen_rx) = seen;
        let (stop_tx, stop_rx) = stop;
        let follow = while_following(&laptop, None, &alice, Some(laptop_id), Following::Inbox, async {
            seen_rx.await.unwrap();
            stop_rx.await.unwrap();
            7
        });
        let check = async {
            let mut found = HashSet::new();
            for _ in 0..50 {
                found = present.following(&alice, devices, Following::Inbox).await;
                if !found.is_empty() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            assert_eq!(found, HashSet::from([laptop_id]), "the laptop follows the inbox");
            assert!(present.following(&alice, devices, Following::Approvals).await.is_empty());
            seen_tx.send(()).unwrap();

            // Bob sees where alice reads but does not move it; an ant sees nothing of it.
            let b_present = Present::new(&b_js, None).await.unwrap();
            assert_eq!(b_present.following(&alice, devices, Following::Inbox).await, HashSet::from([laptop_id]));
            assert_eq!(online(&b_js).await.unwrap(), HashSet::from([alice.clone()]));
            let b_kv = DirectKv::new(&b_js, None, PRESENCE_BUCKET).await.unwrap();
            assert!(b_kv.put(presence_key(&alice, &phone_id, Following::Inbox), "{}").await.is_err());
            assert!(b_kv.delete(presence_key(&alice, &laptop_id, Following::Inbox)).await.is_err());
            assert!(b_js.get_key_value(PRESENCE_BUCKET).await.is_err(), "bob gets the bucket's stream info");
            b_kv.put(presence_key(&bob, &b_id, Following::Inbox), "{}").await.unwrap();
            assert_eq!(present.following(&alice, devices, Following::Inbox).await, HashSet::from([laptop_id]));
            assert_eq!(online(&phone).await.unwrap(), HashSet::from([alice.clone(), bob.clone()]));
            b_kv.delete(presence_key(&bob, &b_id, Following::Inbox)).await.unwrap();
            assert_eq!(online(&phone).await.unwrap(), HashSet::from([alice.clone()]), "bob left");
            // A message a stream relayed onto bob's key, as stored there: bob shows as away.
            let mut headers = async_nats::HeaderMap::new();
            let stream_headers = [
                ("Nats-Stream", "KV_ants_trail_runs"),
                ("Nats-Subject", "$KV.ants_trail_runs.dev-a.x"),
                ("Nats-Sequence", "1"),
            ];
            stream_headers.into_iter().for_each(|(name, value)| headers.insert(name, value));
            let onto = format!("$KV.{PRESENCE_BUCKET}.{}", presence_key(&bob, &b_id, Following::Inbox));
            b_js.publish_with_headers(onto, headers, "{}".into()).await.unwrap().await.unwrap();
            assert_eq!(online(&phone).await.unwrap(), HashSet::from([alice.clone()]), "a relayed presence");
            let (_, ant) = server.connect_as(&p("dev-a"), Role::Ant).await;
            assert!(online(&ant).await.is_err(), "an ant reads the presences");
            let ant_kv = DirectKv::new(&ant, None, PRESENCE_BUCKET).await.unwrap();
            assert!(ant_kv.get(presence_key(&alice, &laptop_id, Following::Inbox)).await.is_err());
            stop_tx.send(()).unwrap();
        };
        let (out, ()) = tokio::join!(follow, check);
        assert_eq!(out, 7);
        assert!(present.following(&alice, devices, Following::Inbox).await.is_empty(), "gone once it ends");
        assert!(online(&phone).await.unwrap().is_empty(), "nobody online once it ends");

        let deviceless = while_following(&phone, None, &alice, None, Following::Inbox, async {
            present.following(&alice, devices, Following::Inbox).await
        });
        assert!(deviceless.await.is_empty(), "no device, no presence");
    }

    /// `ants init` under a human's rights leaves the bucket denying rollups, which the KV configuration a create sends
    /// cannot say: a device still keeps its presence there, and the rollups stay denied.
    #[tokio::test]
    async fn a_device_is_present_on_the_bucket_ants_init_made() {
        let Some(server) = Server::start() else { return };
        let alice = p("alice");
        let (laptop, laptop_id) = device(&server, &alice, "laptop").await;
        let creds = server.dir().join("alice-laptop.creds");
        let rights = crate::people::humans::Rights::from_creds(Some(&creds)).unwrap();
        ants_daemon::hub::init(&laptop, |s| rights.may_publish(s)).await.unwrap();
        ensure_bucket(&laptop).await.unwrap();

        let present = Present::new(&laptop, None).await.unwrap();
        let (seen_tx, seen_rx) = tokio::sync::oneshot::channel::<()>();
        let follow = while_following(&laptop, None, &alice, Some(laptop_id), Following::Inbox, seen_rx);
        let check = async {
            let mut found = HashSet::new();
            for _ in 0..50 {
                found = present.following(&alice, [laptop_id], Following::Inbox).await;
                if !found.is_empty() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            assert_eq!(found, HashSet::from([laptop_id]), "the laptop follows the inbox");
            assert_eq!(online(&laptop).await.unwrap(), HashSet::from([alice.clone()]));
            seen_tx.send(()).unwrap();
        };
        let (_, ()) = tokio::join!(follow, check);

        let mut headers = async_nats::HeaderMap::new();
        headers.insert("Nats-Rollup", "sub");
        let subject = format!("$KV.{PRESENCE_BUCKET}.{}", presence_key(&alice, &laptop_id, Following::Inbox));
        let rollup = laptop.publish_with_headers(subject, headers, "".into()).await.unwrap().await;
        assert!(rollup.is_err(), "the bucket denies rollups");
    }

    /// A restart of nats-server drops the bucket, held in memory: the following CLI creates it again and its presence
    /// is back within a heartbeat of reconnecting, the colony bucket with it.
    #[tokio::test]
    async fn a_following_device_is_present_again_after_the_server_restarts() {
        let Some(mut server) = Server::start_restartable() else { return };
        let alice = p("alice");
        let (laptop, laptop_id) = device(&server, &alice, "laptop").await;
        let (phone, _) = device(&server, &alice, "phone").await;
        let present = Present::new(&phone, None).await.unwrap();
        let following = async || present.following(&alice, [laptop_id], Following::Inbox).await.contains(&laptop_id);

        let heartbeat = Duration::from_millis(200);
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let follow = following_every(heartbeat, &laptop, None, &alice, Some(laptop_id), Following::Inbox, stop_rx);
        let check = async {
            crate::test_support::eventually("the laptop following", following).await;
            server.stop();
            server.start_again();
            let within = Duration::from_secs(20);
            ants_test_support::eventually_within(within, "the laptop following after the restart", following).await;
            let colony = phone.get_key_value(ants_proto::COLONY_BUCKET).await;
            assert!(colony.is_ok(), "the colony bucket is back: {:?}", colony.err());
            stop_tx.send(()).unwrap();
        };
        let (_, ()) = tokio::join!(follow, check);
    }
}
