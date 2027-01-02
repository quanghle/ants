//! Delivering events to the hub ([`Bus`]): each webhook's connection, deduplicated by event id in
//! [`WEBHOOKS_BUCKET`], to its ant, to the members of its channel, or to its board as a task of untrusted origin the
//! keeper creates ([`Bus::create_task`]).

use std::path::Path;
use std::time::Duration;

use ants_daemon::bus;
use ants_daemon::records::direct_kv::DirectKv;
use ants_daemon::records::owners;
use ants_daemon::schedule::Mentions;
use ants_proto::{
    BoardPrefix, CHANNELS_BUCKET, COLONY_BUCKET, ChannelEntry, ChannelId, ChannelPost, ColonyEntry, Destination,
    Envelope, JsDomain, Requester, TaskDraft, TaskId, TaskOp, TaskOutcome, TaskRequest, ThreadId, TrailStart, UserId,
    Uuid, WEBHOOKS_BUCKET, subject, webhook_marker_key,
};
use anyhow::{Context as _, Result};
use async_nats::jetstream;
use async_nats::jetstream::stream::DirectGetErrorKind;
use serde::{Deserialize, Serialize};

use super::ACK_TIMEOUT;

/// What [`WEBHOOKS_BUCKET`] keeps of a delivered event.
#[derive(Serialize, Deserialize)]
pub(super) struct Seen {
    thread: ThreadId,
    seq: u64,
    /// The task created on a board, whose origin is `thread` and whose record `seq`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    task: Option<TaskId>,
}

/// A webhook's, or a schedule's, connection to the hub, as itself.
pub(crate) struct Bus {
    pub(crate) client: async_nats::Client,
    js: jetstream::Context,
    js_domain: Option<JsDomain>,
    /// Without stream info, which would list the events of every webhook.
    seen: DirectKv,
    /// Puts its marker, the version of ants this runs ([`ants_proto::Serving`]), every [`SERVING_EVERY`](ants_proto::SERVING_EVERY).
    keeper: tokio::task::JoinHandle<()>,
}

impl Drop for Bus {
    fn drop(&mut self) {
        self.keeper.abort();
    }
}

/// An event to deliver, once.
pub(crate) struct Delivery<'a> {
    pub(crate) from: &'a UserId,
    pub(crate) destination: &'a Destination,
    pub(crate) mentions: &'a Mentions,
    pub(crate) owner: Option<&'a UserId>,
    /// The tool rules the thread is narrowed to ([`Envelope::allow`]).
    pub(crate) allow: Option<&'a [String]>,
    /// Its key in [`WEBHOOKS_BUCKET`] ([`webhook_seen_key`]).
    ///
    /// [`webhook_seen_key`]: ants_proto::webhook_seen_key
    pub(crate) key: String,
    /// The stream's `Nats-Msg-Id` of the message.
    pub(crate) message_id: String,
    pub(crate) text: String,
    /// The trail run the ant is to start ([`Envelope::trail_start`]); for an ant only.
    pub(crate) trail: Option<&'a TrailStart>,
    /// The task to create, for a board, `text` its body.
    pub(crate) task: Option<NewTask<'a>>,
}

/// The task an event creates on a board.
pub(crate) struct NewTask<'a> {
    pub(crate) title: String,
    pub(crate) priority: u8,
    pub(crate) area: Option<&'a str>,
}

/// The thread an event went to, if known, and whether it went there before; for a board, the task it created, or
/// the keeper's refusal of it.
pub(crate) struct Delivered {
    pub(crate) thread: Option<ThreadId>,
    pub(crate) duplicate: bool,
    pub(crate) task: Option<TaskId>,
    pub(crate) refused: Option<String>,
}

impl Bus {
    /// Connect as `name`, and open the bucket of delivered events, waiting for both as long as it takes.
    pub(crate) async fn connect(
        name: &UserId,
        creds: Option<&Path>,
        nats: &str,
        js_domain: Option<&JsDomain>,
        client_name: &str,
    ) -> Result<Self> {
        let pending = std::future::pending();
        let (client, mut js) =
            bus::connect_retrying(nats, creds, js_domain, name, client_name, pending).await?.context("stopped")?;
        js.set_timeout(ACK_TIMEOUT);
        let seen = DirectKv::new(&js, js_domain, WEBHOOKS_BUCKET).await?;
        let mut delay = Duration::from_secs(1);
        loop {
            let error = match seen.exists(name).await {
                Ok(true) => break,
                Ok(false) => format!("no bucket {WEBHOOKS_BUCKET}"),
                Err(e) => format!("{e:#}"),
            };
            tracing::warn!(user = %name, error, retry_in = ?delay, "no bucket {WEBHOOKS_BUCKET} yet: `ants-server init` creates it");
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(Duration::from_secs(30));
        }
        let marker = crate::release::versions::serving().await;
        let keeper =
            tokio::spawn(crate::release::versions::keep_putting(seen.clone(), webhook_marker_key(name), marker));
        Ok(Self { client, js, js_domain: js_domain.cloned(), seen, keeper })
    }

    /// Deliver `event` as a new thread unless it was delivered already, and return once the hub's stream stored it.
    pub(crate) async fn deliver(&self, event: Delivery<'_>) -> Result<Delivered> {
        let Delivery { from, destination, mentions, owner, allow, key, message_id, text, trail, task } = event;
        let allow = allow.map(<[String]>::to_vec);
        if let Some(seen) = self.seen(&key).await? {
            return Ok(Delivered { thread: Some(seen.thread), duplicate: true, task: seen.task, refused: None });
        }
        let (subject, payload, thread) = match destination {
            Destination::Board(board) => {
                let task = task.context("a webhook delivering to a board names its task")?;
                return self.create_task(from, board, &key, text, task).await;
            }
            Destination::Ant(ant) => {
                let message = Envelope::new(from.clone(), ant.clone(), text)
                    .with_owner(owner.cloned())
                    .with_allow(allow)
                    .starting(trail.cloned())
                    .from_webhook();
                if let Some(owner) = owner {
                    owners::recording(&self.js, self.js_domain.as_ref(), &message.thread_id, ant, owner).await;
                }
                (message.subject(), serde_json::to_vec(&message)?, message.thread_id)
            }
            Destination::Channel(channel) => {
                let mentions = match mentions {
                    Mentions::Nobody => Vec::new(),
                    Mentions::Listed(mentions) => mentions.clone(),
                    Mentions::Members => members(&self.js, channel).await?,
                };
                let post = ChannelPost::new(channel.clone(), from.clone(), text)
                    .with_owner(owner.cloned())
                    .with_allow(allow)
                    .from_webhook(mentions);
                (post.subject(), serde_json::to_vec(&post)?, post.thread_id)
            }
        };
        let message = jetstream::message::PublishMessage::build().payload(payload.into()).message_id(message_id);
        let ack = match self.js.send_publish(subject.clone(), message).await?.await {
            Ok(ack) => ack,
            Err(e) => return Err(bus::explain(&self.js, &subject, e).await).context("waiting for the hub to store it"),
        };
        if ack.duplicate {
            let seen = self.seen(&key).await.inspect_err(|e| tracing::debug!("the duplicate's thread unknown: {e:#}"));
            let thread = seen.ok().flatten().map(|seen| seen.thread);
            return Ok(Delivered { thread, duplicate: true, task: None, refused: None });
        }
        self.record(from, &key, &Seen { thread: thread.clone(), seq: ack.sequence, task: None }).await?;
        Ok(Delivered { thread: Some(thread), duplicate: false, task: None, refused: None })
    }

    /// Ask the keeper to create `task` on `board` as webhook `from`, `text` its body, the event of `key`: on the
    /// webhook's own subject for the board, which its credentials pin, the keeper marking it of untrusted origin
    /// whatever the request says. The request's id comes from `key`, so an event delivered twice at once, or again
    /// after its record was lost, is answered with the task first created, from the log.
    async fn create_task(
        &self,
        from: &UserId,
        board: &BoardPrefix,
        key: &str,
        text: String,
        task: NewTask<'_>,
    ) -> Result<Delivered> {
        let origin = ThreadId::generate();
        let mut draft = TaskDraft::new(task.title, task.priority);
        draft.body = text;
        draft.area = task.area.map(str::to_owned);
        draft.origin = Some(origin.clone());
        draft.untrusted = true;
        let op = TaskOp::Create { board: board.clone(), parent: None, draft };
        let mut request = TaskRequest::new(&Requester::Webhook(from.clone()), op);
        request.id = request_id(key);
        let outcome = ants_daemon::tasks::keeper::request(&self.client, &request).await?;
        let (task, seq) = match outcome {
            Some(TaskOutcome::Applied { task, last }) => (task, last),
            Some(TaskOutcome::Refused { refusal }) => {
                let refused = Some(refusal.to_string());
                return Ok(Delivered { thread: None, duplicate: false, task: None, refused });
            }
            Some(TaskOutcome::Changed { task }) => anyhow::bail!("the keeper answered that task {task} changed"),
            Some(_) => anyhow::bail!("unexpected blocker ledger answer to a webhook task creation"),
            None => anyhow::bail!("no keeper answered within {}s", ants_proto::TASKADM_WAIT.as_secs()),
        };
        let thread = Some(origin.clone());
        self.record(from, key, &Seen { thread: origin, seq, task: Some(task.clone()) }).await?;
        Ok(Delivered { thread, duplicate: false, task: Some(task), refused: None })
    }

    /// Record `seen` under `key`, the event delivered, trying three times.
    async fn record(&self, from: &UserId, key: &str, seen: &Seen) -> Result<()> {
        let seen = serde_json::to_vec(seen)?;
        for attempt in 1..=3 {
            match self.seen.create(key, seen.clone()).await {
                Ok(_) => break,
                Err(e) => {
                    tracing::warn!(user = %from, error = format!("{e:#}"), attempt, "recording a delivered event");
                    tokio::time::sleep(Duration::from_millis(200 * attempt)).await;
                }
            }
        }
        Ok(())
    }

    /// Whether `ant` is paused, as its colony entry says: not when it has none, its daemon stopped.
    pub(crate) async fn paused(&self, ant: &UserId) -> Result<bool> {
        let bucket = self.js.get_stream_no_info(subject::kv_stream(COLONY_BUCKET)).await?;
        match bucket.direct_get_last_for_subject(subject::colony(ant)).await {
            Ok(entry) if entry.payload.is_empty() => Ok(false),
            Ok(entry) => {
                let entry: ColonyEntry = serde_json::from_slice(&entry.payload).context("reading the colony entry")?;
                Ok(entry.paused.is_some())
            }
            Err(e) if e.kind() == DirectGetErrorKind::NotFound => Ok(false),
            Err(e) => Err(e).context("reading the colony entry"),
        }
    }

    async fn seen(&self, key: &str) -> Result<Option<Seen>> {
        let found = self.seen.get(key).await.context("reading the webhooks bucket")?;
        Ok(found.and_then(|value| serde_json::from_slice(&value).ok()))
    }
}

/// The members of `channel` now; none when it does not exist.
pub(super) async fn members(js: &jetstream::Context, channel: &ChannelId) -> Result<Vec<UserId>> {
    let bucket = js.get_stream_no_info(subject::kv_stream(CHANNELS_BUCKET)).await?;
    match bucket.direct_get_last_for_subject(subject::channel_entry(channel)).await {
        Ok(entry) if entry.payload.is_empty() => Ok(Vec::new()),
        Ok(entry) => {
            let entry: ChannelEntry = serde_json::from_slice(&entry.payload).context("reading the channel")?;
            Ok(entry.members)
        }
        Err(e) if e.kind() == DirectGetErrorKind::NotFound => Ok(Vec::new()),
        Err(e) => Err(e).context("reading the channel"),
    }
}

/// The id of the task request for the event of `key`: a version 8 id of its SHA-256, the same for every delivery of
/// the event, its last 62 bits as random as a version 7 id's, which the keeper allots the task's id from.
fn request_id(key: &str) -> Uuid {
    let digest = ring::digest::digest(&ring::digest::SHA256, key.as_bytes());
    let mut bytes = [0; 16];
    bytes.copy_from_slice(&digest.as_ref()[..16]);
    bytes[6] = (bytes[6] & 0x0f) | 0x80;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Uuid::from_bytes(bytes)
}
