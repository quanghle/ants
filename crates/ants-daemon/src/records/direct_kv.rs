//! KV buckets read by direct gets and written by plain publishes alone. A `kv::Store` asks for its bucket's stream info
//! (`STREAM.INFO`) on opening, and credentials allowing that allow listing every subject of the stream, which is every
//! key of the bucket. So an ant reads and writes its own keys of [`ants_proto::SESSIONS_BUCKET`] and
//! [`ants_proto::ATTEMPTS_BUCKET`], and reads [`ants_proto::OWNERS_BUCKET`], through a [`DirectKv`], and its credentials
//! allow no stream info of these buckets. A webhook reads and records the events it delivered, under its own keys of
//! [`ants_proto::WEBHOOKS_BUCKET`], the same way.
//!
//! A stream may store a message it sent, rather than a writer put, on any key ([`crate::bus::relayed`]). Every read
//! skips such a message. The readers of a bucket keeping each key's earlier messages, as the trails' buckets do
//! ([`crate::hub`]), read past it to the last message the key's writer put ([`DirectKv::past_relays`]).

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

#[cfg(doc)]
use ants_client::lasts::MULTI_LAST_MAX;
use ants_client::lasts::{LastGot, Lasts, SubjectsListed};
use ants_client::requests::{DIRECT_BATCH, Position, REQUEST_WAIT, Stored};
use ants_client::tasks::KeyMessage;
use ants_proto::{JsDomain, UserId, subject};
use anyhow::{Context as _, Result, anyhow, bail};
use async_nats::jetstream::context::{PublishError, PublishErrorKind};
use async_nats::jetstream::message::StreamMessage;
use async_nats::jetstream::response::Response;
use async_nats::jetstream::stream::{DirectGetError, DirectGetErrorKind, Stream};
use async_nats::jetstream::{self, consumer};
use async_nats::{HeaderMap, RequestErrorKind, StatusCode};
use futures::{StreamExt as _, TryStreamExt as _};

use crate::bus::relayed::{self, Gets, GetsError, Got, Read};
use crate::stream::reading::create_reader;

/// The header marking a KV delete or purge, and its values.
const KV_OPERATION: &str = "KV-Operation";
const DELETED: [&str; 2] = ["DEL", "PURGE"];
/// The header making the stream refuse a message unless the last on its subject has the given sequence (0: none).
const EXPECTED_LAST_SUBJECT_SEQUENCE: &str = "Nats-Expected-Last-Subject-Sequence";
/// The header making the stream refuse a message unless its last message has the given sequence.
const EXPECTED_LAST_SEQUENCE: &str = "Nats-Expected-Last-Sequence";
/// How often [`DirectKv::put_sequenced`] tries while other keys keep changing.
const SEQUENCED_TRIES: usize = 10;
/// The header making the stream remove a message after the given number of seconds, if it allows per-message TTLs.
const TTL: &str = "Nats-TTL";
/// How long [`DirectKv::lookup`] waits for the stream list telling whether a bucket whose direct get timed out exists.
const LIST_WAIT: Duration = Duration::from_secs(2);
/// How long a reader consumer left behind by an interrupted read past a relayed message lives on.
const READER_INACTIVE: Duration = Duration::from_secs(30);

/// A KV bucket of history 1 that allows direct gets, as [`crate::bus`] creates them.
#[derive(Clone)]
pub struct DirectKv {
    js: jetstream::Context,
    stream: Stream<()>,
    bucket: String,
    /// What puts and deletes go through: the JetStream API of the hub's domain, if it has one, as with `kv::Store`.
    api: String,
    /// Whether reads name their key in the request rather than in the subject ([`DirectKv::whole`]).
    whole: bool,
    /// How a read of a key whose last message a stream relayed finds the last one its writer put; None: it fails.
    past: Option<Past>,
}

/// The stream identity, cursor and server clock from the same `STREAM.INFO` answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StreamHead {
    pub created: SystemTime,
    pub last: u64,
    pub now: chrono::DateTime<chrono::Utc>,
}

/// How a read finds a key's last message its writer put, past those a stream relayed.
#[derive(Clone)]
enum Past {
    /// By batched direct gets naming no subject ([`DirectKv::whole`]).
    Gets,
    /// Through the reader consumer named, its filter pinned to the user's own keys by its credentials, created for the
    /// read and deleted after it, one read at a time.
    Consumer { reader: String, held: Arc<tokio::sync::Mutex<()>> },
}

/// A message a writer put under a key.
struct Put {
    payload: Vec<u8>,
    headers: HeaderMap,
    time: SystemTime,
}

/// A message of a bucket's stream, as [`DirectKv::entries_after`] reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Entry {
    /// What a writer put under `key`, None for a delete, stored at `at` by the server's clock.
    Put { seq: u64, key: String, value: Option<Vec<u8>>, at: SystemTime },
    /// A message a stream relayed, which no reader takes.
    Relayed { seq: u64 },
}

/// The last message its writer put under each key, as [`DirectKv::lasts`] reads them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LastPuts {
    /// Oldest first; a delete with no value.
    pub messages: Vec<KeyMessage>,
    /// The stream sequence they are read as of: each is its key's last message stored up to it, past those a stream
    /// relayed. 0 when nothing matched.
    pub upto: u64,
}

impl Entry {
    pub fn seq(&self) -> u64 {
        match self {
            Self::Put { seq, .. } | Self::Relayed { seq } => *seq,
        }
    }
}

/// What a direct get of a key found.
pub enum Lookup {
    Value(Vec<u8>),
    /// The key has no value, or was deleted.
    NoValue,
    NoBucket,
}

impl DirectKv {
    /// The bucket `bucket`, without a request: whether it exists shows on the first read. `js_domain` is the domain `js`
    /// was made for ([`crate::bus::jetstream`]).
    pub async fn new(js: &jetstream::Context, js_domain: Option<&JsDomain>, bucket: &str) -> Result<Self> {
        let stream =
            js.get_stream_no_info(subject::kv_stream(bucket)).await.with_context(|| format!("naming {bucket}"))?;
        let api = js_domain.map_or_default(|domain| format!("$JS.{domain}.API."));
        Ok(Self { js: js.clone(), stream, bucket: bucket.to_owned(), api, whole: false, past: None })
    }

    /// [`DirectKv::new`], for credentials that may read the whole bucket by direct gets naming no subject
    /// (`$JS.API.DIRECT.GET.KV_<bucket>`) rather than its keys one by one: such a get names its key in the request.
    pub async fn whole(js: &jetstream::Context, js_domain: Option<&JsDomain>, bucket: &str) -> Result<Self> {
        Ok(Self { whole: true, ..Self::new(js, js_domain, bucket).await? })
    }

    /// Name another bucket on the same server and domain, with direct gets naming the key in the subject.
    pub(crate) async fn exact_bucket(&self, bucket: &str) -> Result<Self> {
        Ok(Self { whole: false, ..self.whole_bucket(bucket).await? })
    }

    /// The JetStream context it reads through.
    pub(crate) fn js(&self) -> &jetstream::Context {
        &self.js
    }

    /// The stream's identity, last sequence and server time, or none if the bucket is gone.
    pub(crate) async fn head(&self) -> Result<Option<StreamHead>> {
        #[derive(serde::Deserialize)]
        struct Info {
            created: chrono::DateTime<chrono::Utc>,
            state: State,
            ts: chrono::DateTime<chrono::Utc>,
        }
        #[derive(serde::Deserialize)]
        struct State {
            last_seq: u64,
        }
        let subject = format!("STREAM.INFO.{}", subject::kv_stream(&self.bucket));
        let answer: Response<Info> = self.js.request(subject, &serde_json::json!({})).await?;
        match answer {
            Response::Ok(info) => {
                Ok(Some(StreamHead { created: info.created.into(), last: info.state.last_seq, now: info.ts }))
            }
            Response::Err { error } if error.code() == 404 => Ok(None),
            Response::Err { error } => Err(error.into()),
        }
    }

    /// The server clock from the stream's info, if these credentials can ask for it.
    pub(crate) async fn server_now(&self) -> Result<chrono::DateTime<chrono::Utc>> {
        crate::bus::server_now(&self.js, &subject::kv_stream(&self.bucket)).await
    }

    /// Name another bucket on the same server and domain, with whole-bucket direct gets.
    pub(crate) async fn whole_bucket(&self, bucket: &str) -> Result<Self> {
        let stream =
            self.js.get_stream_no_info(subject::kv_stream(bucket)).await.with_context(|| format!("naming {bucket}"))?;
        Ok(Self {
            js: self.js.clone(),
            stream,
            bucket: bucket.to_owned(),
            api: self.api.clone(),
            whole: true,
            past: None,
        })
    }

    /// For a bucket keeping each key's earlier messages, read [`DirectKv::whole`]: a key whose last message a stream
    /// relayed reads as the last message its writer put, found by batched direct gets.
    #[must_use]
    pub fn past_relays(self) -> Self {
        Self { past: Some(Past::Gets), ..self }
    }

    /// [`DirectKv::past_relays`] for credentials reading their own keys one by one: through the consumer `reader`,
    /// which they may create on the bucket's stream filtering their own keys, take messages from and delete.
    #[must_use]
    pub fn past_relays_through(self, reader: String) -> Self {
        Self { past: Some(Past::Consumer { reader, held: Arc::default() }), ..self }
    }

    /// Whether the bucket exists, found by reading a key of `ant`'s, which its credentials allow.
    pub async fn exists(&self, ant: &UserId) -> Result<bool> {
        Ok(!matches!(self.lookup(format!("{ant}.probe")).await?, Lookup::NoBucket))
    }

    /// The value of `key`; None when it has none or was deleted. Fails when the bucket does not exist, or the hub is
    /// out of reach ([`crate::bus::OutOfReach`]), as every read does.
    pub async fn get(&self, key: impl AsRef<str>) -> Result<Option<Vec<u8>>> {
        let key = key.as_ref();
        match self.lookup(key).await? {
            Lookup::Value(value) => Ok(Some(value)),
            Lookup::NoValue => Ok(None),
            Lookup::NoBucket => Err(anyhow!("reading {key}: there is no bucket {}", self.bucket)),
        }
    }

    pub async fn lookup(&self, key: impl AsRef<str>) -> Result<Lookup> {
        Ok(self.lookup_last(key).await?.0)
    }

    /// [`DirectKv::lookup`], with the stream sequence of the key's last message (0 for none), which
    /// [`DirectKv::update`] expects.
    pub async fn lookup_last(&self, key: impl AsRef<str>) -> Result<(Lookup, u64)> {
        let (found, last, _) = self.lookup_stored(key).await?;
        Ok((found, last))
    }

    /// [`DirectKv::lookup_last`], with when the key's last message was stored (None for none).
    pub async fn lookup_stored(&self, key: impl AsRef<str>) -> Result<(Lookup, u64, Option<SystemTime>)> {
        let (found, last, at, _) = self.lookup_with_marker(key, &[]).await?;
        Ok((found, last, at))
    }

    /// As [`DirectKv::lookup`], also telling when a delete with the given marker was stored.
    pub async fn lookup_marked(&self, key: impl AsRef<str>, marker: &[u8]) -> Result<(Lookup, Option<SystemTime>)> {
        let (found, _, at, marked) = self.lookup_with_marker(key, marker).await?;
        Ok((found, at.filter(|_| marked)))
    }

    /// [`DirectKv::lookup_last`], also saying whether the last stored message's `Nats-Msg-Id` starts with `prefix`.
    pub async fn lookup_with_id_prefix(&self, key: impl AsRef<str>, prefix: &str) -> Result<(Lookup, u64, bool)> {
        let (found, last, _, own) = self
            .lookup_matching(key, |headers, _| {
                headers.get(async_nats::header::NATS_MESSAGE_ID).is_some_and(|v| v.as_str().starts_with(prefix))
            })
            .await?;
        Ok((found, last, own))
    }

    /// [`DirectKv::lookup_last`], also returning the last stored message's `Nats-Msg-Id` from the same read.
    pub async fn lookup_last_with_id(&self, key: impl AsRef<str>) -> Result<(Lookup, u64, Option<String>)> {
        let (found, last, _, id) = self
            .lookup_matching(key, |headers, _| {
                headers.get(async_nats::header::NATS_MESSAGE_ID).map(|id| id.as_str().to_owned())
            })
            .await?;
        Ok((found, last, id))
    }

    async fn lookup_with_marker(
        &self,
        key: impl AsRef<str>,
        marker: &[u8],
    ) -> Result<(Lookup, u64, Option<SystemTime>, bool)> {
        self.lookup_matching(key, |headers, payload| {
            !marker.is_empty()
                && headers.get(KV_OPERATION).is_some_and(|op| op.as_str() == DELETED[0])
                && payload == marker
        })
        .await
    }

    async fn lookup_matching<T: Default>(
        &self,
        key: impl AsRef<str>,
        matches: impl FnOnce(&HeaderMap, &[u8]) -> T,
    ) -> Result<(Lookup, u64, Option<SystemTime>, T)> {
        let key = key.as_ref();
        let unanswered = |got: &Result<StreamMessage, DirectGetError>| {
            let kind = got.as_ref().err().map(DirectGetError::kind);
            matches!(kind, Some(DirectGetErrorKind::ErrorResponse(StatusCode::NO_RESPONDERS, _)))
        };
        let mut got = self.last(key).await;
        // No stream answers: a missing bucket, unless no JetStream of the hub answers at all, as behind a leaf node
        // whose uplink is down. That may have come up since: a stream that is there answers then.
        if unanswered(&got) {
            if !crate::bus::in_reach(&self.js).await {
                return Err(anyhow!(crate::bus::OutOfReach)).with_context(|| format!("reading {key}"));
            }
            got = self.last(key).await;
        }
        let msg = match got {
            Ok(msg) => msg,
            Err(e) if e.kind() == DirectGetErrorKind::NotFound => return Ok((Lookup::NoValue, 0, None, T::default())),
            Err(e) if matches!(e.kind(), DirectGetErrorKind::ErrorResponse(StatusCode::NO_RESPONDERS, _)) => {
                return Ok((Lookup::NoBucket, 0, None, T::default()));
            }
            // Through a leaf node with its uplink up, the hub drops a direct get no stream answers, so a missing bucket
            // times out rather than answering no responders: a stream list naming no stream for the key tells.
            Err(e) if e.kind() == DirectGetErrorKind::TimedOut && self.listed(key).await == Some(false) => {
                return Ok((Lookup::NoBucket, 0, None, T::default()));
            }
            Err(e) => return Err(e).with_context(|| format!("reading {key}")),
        };
        let put = if relayed::stored_relayed(Some(&msg.headers), &msg.payload, Read::DirectGet) {
            let Some(past) = &self.past else {
                bail!("reading {key}: its entry is a message a stream relayed, not one its writer put");
            };
            tracing::warn!(key, bucket = self.bucket, "reading past a message a stream relayed onto the key");
            Box::pin(self.last_put(past, key)).await.with_context(|| format!("reading {key} past a relayed message"))?
        } else {
            Some(Put { payload: msg.payload.to_vec(), headers: msg.headers, time: msg.time.into() })
        };
        // The sequence stays the key's last message's, a relayed one too, which a write expecting it expects.
        let Some(put) = put else { return Ok((Lookup::NoValue, msg.sequence, None, T::default())) };
        let matched = matches(&put.headers, &put.payload);
        let found = if is_deleted(&put.headers) { Lookup::NoValue } else { Lookup::Value(put.payload) };
        Ok((found, msg.sequence, Some(put.time), matched))
    }

    /// The last message its writer put under `key`, past those a stream relayed; None when there is none.
    async fn last_put(&self, past: &Past, key: &str) -> Result<Option<Put>> {
        match past {
            Past::Gets => {
                let mut last = None;
                self.each_stored(key, |got| {
                    if let Got::Stored(stored) = got {
                        let (headers, time) = (headers_of(&stored), stored.stored_at.into());
                        last = Some(Put { payload: stored.payload, headers, time });
                    }
                })
                .await?;
                Ok(last)
            }
            Past::Consumer { reader, held } => {
                let _held = held.lock().await;
                self.last_put_through(reader, key).await
            }
        }
    }

    /// [`DirectKv::last_put`] through the consumer `reader`, created filtering `key` alone and deleted after.
    async fn last_put_through(&self, reader: &str, key: &str) -> Result<Option<Put>> {
        let stream = subject::kv_stream(&self.bucket);
        let config = consumer::pull::Config {
            filter_subject: self.subject(key),
            deliver_policy: consumer::DeliverPolicy::All,
            ack_policy: consumer::AckPolicy::None,
            inactive_threshold: READER_INACTIVE,
            memory_storage: true,
            ..Default::default()
        };
        let consumer = create_reader(&self.js, &stream, reader, config).await.context("creating the reader")?;
        let read = async {
            let (mut left, mut last) = (consumer.cached_info().num_pending, None);
            while left > 0 {
                let mut batch =
                    consumer.fetch().max_messages(left.min(DIRECT_BATCH as u64) as usize).messages().await?;
                let mut got = 0;
                while let Some(msg) = batch.next().await {
                    let msg = msg.map_err(|e| anyhow!(e))?;
                    got += 1;
                    let Ok(info) = msg.info() else { continue };
                    if !relayed::stored_relayed(msg.headers.as_ref(), &msg.payload, Read::Consumer) {
                        let time = SystemTime::from(info.published);
                        let headers = msg.headers.clone().unwrap_or_default();
                        last = Some(Put { payload: msg.payload.to_vec(), headers, time });
                    }
                }
                if got == 0 {
                    break;
                }
                left = left.saturating_sub(got);
            }
            Ok(last)
        }
        .await;
        if let Err(e) = self.js.delete_consumer_from_stream(reader, &stream).await {
            tracing::debug!(error = %e, consumer = reader, "deleting the reader");
        }
        read
    }

    /// The last message of `key`, by a direct get naming it in its subject, or in its request for [`DirectKv::whole`].
    async fn last(&self, key: &str) -> Result<StreamMessage, DirectGetError> {
        if !self.whole {
            return self.stream.direct_get_last_for_subject(self.subject(key)).await;
        }
        let request = serde_json::json!({ "last_by_subj": self.subject(key) }).to_string();
        let subject = format!("{}DIRECT.GET.{}", self.request_api(), subject::kv_stream(&self.bucket));
        #[expect(clippy::disallowed_methods, reason = "a direct get's answer, which the stream sends")]
        let msg = match self.js.client().request(subject, request.into()).await {
            Ok(msg) => msg,
            Err(e) if e.kind() == RequestErrorKind::NoResponders => {
                let kind = DirectGetErrorKind::ErrorResponse(StatusCode::NO_RESPONDERS, String::new());
                return Err(DirectGetError::new(kind));
            }
            Err(e) if e.kind() == RequestErrorKind::TimedOut => {
                return Err(DirectGetError::with_source(DirectGetErrorKind::TimedOut, e));
            }
            Err(e) => return Err(DirectGetError::with_source(DirectGetErrorKind::Other, e)),
        };
        match msg.status {
            None => StreamMessage::try_from(msg).map_err(|e| DirectGetError::with_source(DirectGetErrorKind::Other, e)),
            Some(StatusCode::NOT_FOUND) => Err(DirectGetError::new(DirectGetErrorKind::NotFound)),
            Some(status) => {
                Err(DirectGetError::new(DirectGetErrorKind::ErrorResponse(status, msg.description.unwrap_or_default())))
            }
        }
    }

    /// Whether the hub's stream list (`STREAM.LIST`, which every user's credentials allow) names the bucket's stream
    /// among those capturing `key`; None when the list is not had in [`LIST_WAIT`].
    async fn listed(&self, key: &str) -> Option<bool> {
        #[derive(serde::Deserialize)]
        struct Listed {
            #[serde(default)]
            streams: Option<Vec<jetstream::stream::Info>>,
        }
        let filter = serde_json::json!({ "subject": self.subject(key) });
        let list = self.js.request::<_, _, jetstream::response::Response<Listed>>("STREAM.LIST", &filter);
        let Ok(Ok(jetstream::response::Response::Ok(listed))) = tokio::time::timeout(LIST_WAIT, list).await else {
            return None;
        };
        let name = subject::kv_stream(&self.bucket);
        Some(listed.streams.unwrap_or_default().iter().any(|info| info.config.name == name))
    }

    /// The JetStream API prefix of requests, `$JS.API.` or that of the hub's domain.
    fn request_api(&self) -> &str {
        if self.api.is_empty() { "$JS.API." } else { &self.api }
    }

    /// Store `value` under `key` if the key's last message is still the one at stream sequence `last` (0: none), as
    /// [`DirectKv::lookup_last`] found it. Whether it stored the value: false when the key changed meanwhile.
    pub async fn update(&self, key: impl AsRef<str>, value: impl Into<Vec<u8>>, last: u64) -> Result<bool> {
        let key = key.as_ref();
        match self.put_expecting(key, value.into(), last, None).await {
            Ok(()) => Ok(true),
            Err(e) if e.kind() == PublishErrorKind::WrongLastSequence => Ok(false),
            Err(e) => Err(e).with_context(|| format!("storing {key}")),
        }
    }

    /// [`DirectKv::update`] as message `id`, so a retry of a lost ack cannot publish twice.
    pub async fn update_as(
        &self,
        key: impl AsRef<str>,
        value: impl Into<Vec<u8>>,
        last: u64,
        id: &str,
    ) -> Result<bool> {
        Ok(self.update_as_revision(key, value, last, id).await?.is_some())
    }

    /// [`DirectKv::update_as`], returning the exact stream sequence of this write, not a later key read.
    pub async fn update_as_revision(
        &self,
        key: impl AsRef<str>,
        value: impl Into<Vec<u8>>,
        last: u64,
        id: &str,
    ) -> Result<Option<u64>> {
        Ok(self.update_as_revision_checked(key, value, last, id).await?.map(|(sequence, _)| sequence))
    }

    /// [`DirectKv::update_as_revision`], also saying whether JetStream recognized `id` without storing this write.
    pub async fn update_as_revision_checked(
        &self,
        key: impl AsRef<str>,
        value: impl Into<Vec<u8>>,
        last: u64,
        id: &str,
    ) -> Result<Option<(u64, bool)>> {
        let key = key.as_ref();
        let mut headers = HeaderMap::new();
        headers.insert(EXPECTED_LAST_SUBJECT_SEQUENCE, last.to_string().as_str());
        headers.insert("Nats-Msg-Id", id);
        let stored =
            async { self.js.publish_with_headers(self.put_subject(key), headers, value.into().into()).await?.await };
        match stored.await {
            Ok(ack) => Ok(Some((ack.sequence, ack.duplicate))),
            Err(e) if e.kind() == PublishErrorKind::WrongLastSequence => Ok(None),
            Err(e) => Err(e).with_context(|| format!("storing {key}")),
        }
    }

    /// [`DirectKv::update`] for `ttl` (at least a second), as [`DirectKv::put_for`] puts: whether it stored the value.
    pub async fn update_for(
        &self,
        key: impl AsRef<str>,
        value: impl Into<Vec<u8>>,
        last: u64,
        ttl: Duration,
    ) -> Result<bool> {
        let key = key.as_ref();
        match self.put_expecting(key, value.into(), last, Some(ttl)).await {
            Ok(()) => Ok(true),
            Err(e) if e.kind() == PublishErrorKind::WrongLastSequence => Ok(false),
            Err(e) => Err(e).with_context(|| format!("storing {key}")),
        }
    }

    /// Store under `key` the value `value` makes for the stream sequence it is to be stored at, so that it is stored at
    /// that sequence or not at all, if the key's last message is still the one at stream sequence `last` (0: none), as
    /// [`DirectKv::lookup_last`] found it; with no `last`, whatever the key holds. Whether it stored the value: false
    /// when the key changed meanwhile.
    ///
    /// Each try expects the stream's last message at the sequence before; a refusal tells the stream's last sequence,
    /// for the next try. A value made for a sequence it was refused at is never stored there afterwards: the stream
    /// holds another message there by then, or the key changed, which is checked before trying again.
    pub async fn put_sequenced(
        &self,
        key: impl AsRef<str>,
        last: Option<u64>,
        mut value: impl FnMut(u64) -> Result<Vec<u8>>,
    ) -> Result<bool> {
        let key = key.as_ref();
        let mut stream_last = last.unwrap_or_default();
        for _ in 0..SEQUENCED_TRIES {
            let mut headers = HeaderMap::new();
            headers.insert(EXPECTED_LAST_SEQUENCE, stream_last.to_string().as_str());
            if let Some(last) = last {
                headers.insert(EXPECTED_LAST_SUBJECT_SEQUENCE, last.to_string().as_str());
            }
            let payload = value(stream_last + 1)?;
            let stored =
                async { self.js.publish_with_headers(self.put_subject(key), headers, payload.into()).await?.await };
            let refused = match stored.await {
                Ok(_) => return Ok(true),
                Err(e) if e.kind() == PublishErrorKind::WrongLastSequence => e,
                Err(e) => return Err(e).with_context(|| format!("storing {key}")),
            };
            // The stream tells the last sequence of the key when that was the one refused, which the key changing shows.
            if let Some(last) = last
                && self.lookup_last(key).await?.1 != last
            {
                return Ok(false);
            }
            stream_last = reported_last(&refused).with_context(|| format!("storing {key}: {refused:#}"))?;
        }
        Err(anyhow!("storing {key}: the bucket kept changing"))
    }

    /// Store `value` under `key`, once JetStream has it.
    pub async fn put(&self, key: impl AsRef<str>, value: impl Into<Vec<u8>>) -> Result<()> {
        let key = key.as_ref();
        let ack = self.js.publish(self.put_subject(key), value.into().into()).await;
        ack.with_context(|| format!("storing {key}"))?.await.with_context(|| format!("storing {key}"))?;
        Ok(())
    }

    /// [`DirectKv::put`] for `ttl` (at least a second): the stream removes the entry that long after, if it allows
    /// per-message TTLs, and refuses the put otherwise.
    pub async fn put_for(&self, key: impl AsRef<str>, value: impl Into<Vec<u8>>, ttl: Duration) -> Result<()> {
        let key = key.as_ref();
        let mut headers = HeaderMap::new();
        headers.insert(TTL, ttl.as_secs().max(1).to_string().as_str());
        let ack = self.js.publish_with_headers(self.put_subject(key), headers, value.into().into()).await;
        ack.with_context(|| format!("storing {key}"))?.await.with_context(|| format!("storing {key}"))?;
        Ok(())
    }

    /// [`DirectKv::put`] as message `id` (`Nats-Msg-Id`): the stream drops a repeat of it within its duplicate window.
    pub async fn put_as(&self, key: impl AsRef<str>, value: impl Into<Vec<u8>>, id: &str) -> Result<()> {
        let key = key.as_ref();
        let mut headers = HeaderMap::new();
        headers.insert("Nats-Msg-Id", id);
        let ack = self.js.publish_with_headers(self.put_subject(key), headers, value.into().into()).await;
        ack.with_context(|| format!("storing {key}"))?.await.with_context(|| format!("storing {key}"))?;
        Ok(())
    }

    /// Store `value` under `key` unless it has a value, as `kv::Store::create` does: the stream refuses the put when the
    /// key's last message is not the one expected, none or its delete marker. Whether it stored the value.
    pub async fn create(&self, key: impl AsRef<str>, value: impl Into<Vec<u8>>) -> Result<bool> {
        let key = key.as_ref();
        let value = value.into();
        match self.put_expecting(key, value.clone(), 0, None).await {
            Err(e) if e.kind() == PublishErrorKind::WrongLastSequence => {}
            stored => return stored.map(|()| true).with_context(|| format!("storing {key}")),
        }
        let deleted = match self.last(key).await {
            Ok(msg) if is_deleted(&msg.headers) => msg.sequence,
            Ok(msg)
                if self.past.is_some()
                    && relayed::stored_relayed(Some(&msg.headers), &msg.payload, Read::DirectGet) =>
            {
                match self.lookup_last(key).await? {
                    (Lookup::Value(_), _) => return Ok(false),
                    (_, last) => last,
                }
            }
            Ok(_) => return Ok(false),
            Err(e) => return Err(e).with_context(|| format!("reading {key}")),
        };
        match self.put_expecting(key, value, deleted, None).await {
            Ok(()) => Ok(true),
            Err(e) if e.kind() == PublishErrorKind::WrongLastSequence => Ok(false),
            Err(e) => Err(e).with_context(|| format!("storing {key}")),
        }
    }

    async fn put_expecting(
        &self,
        key: &str,
        value: Vec<u8>,
        last: u64,
        ttl: Option<Duration>,
    ) -> Result<(), PublishError> {
        let mut headers = HeaderMap::new();
        headers.insert(EXPECTED_LAST_SUBJECT_SEQUENCE, last.to_string().as_str());
        if let Some(ttl) = ttl {
            headers.insert(TTL, ttl.as_secs().max(1).to_string().as_str());
        }
        self.js.publish_with_headers(self.put_subject(key), headers, value.into()).await?.await?;
        Ok(())
    }

    /// Store `value` under `key` only as the next message of the whole stream after the one at `stream_last`, and while
    /// the key's last message is still the one at `key_last` (0: none): it is stored at `stream_last + 1` or not at
    /// all, so a writer deciding on everything stored up to `stream_last` stores nothing once another message came.
    /// Whether it stored the value.
    pub async fn append(
        &self,
        key: impl AsRef<str>,
        value: impl Into<Vec<u8>>,
        stream_last: u64,
        key_last: u64,
    ) -> Result<bool> {
        let key = key.as_ref();
        let mut headers = HeaderMap::new();
        headers.insert(EXPECTED_LAST_SEQUENCE, stream_last.to_string().as_str());
        headers.insert(EXPECTED_LAST_SUBJECT_SEQUENCE, key_last.to_string().as_str());
        let stored =
            async { self.js.publish_with_headers(self.put_subject(key), headers, value.into().into()).await?.await };
        match stored.await {
            Ok(_) => Ok(true),
            Err(e) if e.kind() == PublishErrorKind::WrongLastSequence => Ok(false),
            Err(e) => Err(e).with_context(|| format!("storing {key}")),
        }
    }

    /// Delete `key`, leaving a delete marker, as `kv::Store::delete` does.
    pub async fn delete(&self, key: impl AsRef<str>) -> Result<()> {
        let key = key.as_ref();
        let mut headers = HeaderMap::new();
        headers.insert(KV_OPERATION, DELETED[0]);
        let ack = self.js.publish_with_headers(self.put_subject(key), headers, Vec::new().into()).await;
        ack.with_context(|| format!("deleting {key}"))?.await.with_context(|| format!("deleting {key}"))?;
        Ok(())
    }

    /// Delete `key`, leaving a delete marker, if the key's last message is still the one at stream sequence `last`, as
    /// [`DirectKv::lookup_last`] found it. With `ttl`, the stream removes the marker that long after (at least a
    /// second), leaving the key no message, if it allows per-message TTLs, and refuses the delete otherwise. Whether
    /// it deleted the key: false when the key changed meanwhile.
    pub async fn delete_expecting(&self, key: impl AsRef<str>, last: u64, ttl: Option<Duration>) -> Result<bool> {
        self.delete_with_marker(key, last, ttl, &[]).await
    }

    /// As [`DirectKv::delete_expecting`], with an opaque marker as the delete's payload rather than a value.
    pub async fn delete_with_marker(
        &self,
        key: impl AsRef<str>,
        last: u64,
        ttl: Option<Duration>,
        marker: &[u8],
    ) -> Result<bool> {
        let key = key.as_ref();
        let mut headers = HeaderMap::new();
        headers.insert(KV_OPERATION, DELETED[0]);
        headers.insert(EXPECTED_LAST_SUBJECT_SEQUENCE, last.to_string().as_str());
        if let Some(ttl) = ttl {
            headers.insert(TTL, ttl.as_secs().max(1).to_string().as_str());
        }
        let deleted =
            async { self.js.publish_with_headers(self.put_subject(key), headers, marker.to_vec().into()).await?.await };
        match deleted.await {
            Ok(_) => Ok(true),
            Err(e) if e.kind() == PublishErrorKind::WrongLastSequence => Ok(false),
            Err(e) => Err(e).with_context(|| format!("deleting {key}")),
        }
    }

    /// The keys matching `filter` that have a message, deleted ones included, from the stream's info: only for
    /// credentials allowed it (`STREAM.INFO`).
    pub async fn keys(&self, filter: &str) -> Result<Vec<String>> {
        let prefix = self.subject("");
        let mut subjects = self.stream.info_with_subjects(self.subject(filter)).await.context("listing keys")?;
        let mut keys = Vec::new();
        while let Some((subject, _)) = subjects.try_next().await.context("listing keys")? {
            keys.extend(subject.strip_prefix(&prefix).map(str::to_owned));
        }
        Ok(keys)
    }

    /// Hand `each` the key and value of every entry under the keys matching `filter`, as its writer last put it, in
    /// the order they were put, deleted entries left out: batched direct gets naming no subject, for credentials
    /// allowed them ([`DirectKv::whole`]). A message a stream relayed is skipped, leaving the key as its writer put it
    /// before, when the bucket keeps it. Fails when the bucket does not exist.
    pub async fn scan(&self, filter: &str, mut each: impl FnMut(&str, &[u8])) -> Result<()> {
        let prefix = self.subject("");
        let mut last: HashMap<String, (u64, Option<Vec<u8>>)> = HashMap::new();
        self.each_stored(filter, |got| match got {
            Got::Stored(stored) => {
                if let Some(key) = stored.subject.strip_prefix(prefix.as_str()) {
                    let operation = stored.headers.iter().find(|(name, _)| name == KV_OPERATION);
                    let deleted = operation.is_some_and(|(_, op)| DELETED.contains(&op.as_str()));
                    last.insert(key.to_owned(), (stored.seq, (!deleted).then_some(stored.payload)));
                }
            }
            Got::Relayed { subject, .. } => tracing::warn!(%subject, "skipping an entry a stream relayed"),
            Got::More | Got::End => {}
        })
        .await?;
        let mut entries: Vec<_> = last.into_iter().filter_map(|(key, (seq, value))| Some((seq, key, value?))).collect();
        entries.sort_unstable_by_key(|(seq, ..)| *seq);
        for (_, key, value) in entries {
            each(&key, &value);
        }
        Ok(())
    }

    /// Every message stored after stream sequence `after` under the keys matching `filter`, oldest first: a writer's
    /// put or delete with its key, or a message a stream relayed, which only moves the sequence on. Batched direct gets
    /// naming no subject ([`DirectKv::whole`]). Fails when the bucket does not exist.
    pub async fn entries_after(&self, filter: &str, after: u64) -> Result<Vec<Entry>> {
        self.entries_from(filter, Position::from_seq(after + 1)).await
    }

    /// [`DirectKv::entries_after`] from `at` on: from a sequence, or from the first message stored at a time or later.
    pub async fn entries_from(&self, filter: &str, at: Position) -> Result<Vec<Entry>> {
        let mut entries = Vec::new();
        self.each_from(filter, at, |entry| entries.push(entry)).await?;
        Ok(entries)
    }

    /// Hand `each` the entries [`DirectKv::entries_from`] lists, one by one as they are read, keeping none.
    pub async fn each_from(&self, filter: &str, at: Position, mut each: impl FnMut(Entry)) -> Result<()> {
        self.each_through(filter, at, None, &mut each).await
    }

    /// Read from `at` through `through`, stopping before handling a later entry.
    pub async fn each_through(
        &self,
        filter: &str,
        at: Position,
        through: Option<u64>,
        mut each: impl FnMut(Entry),
    ) -> Result<()> {
        let prefix = self.subject("");
        self.each_stored_through(filter, at, through, |got| match got {
            Got::Stored(stored) => {
                let Some(key) = stored.subject.strip_prefix(prefix.as_str()) else { return };
                let operation = stored.headers.iter().find(|(name, _)| name == KV_OPERATION);
                let deleted = operation.is_some_and(|(_, op)| DELETED.contains(&op.as_str()));
                let value = (!deleted).then_some(stored.payload);
                each(Entry::Put { seq: stored.seq, key: key.to_owned(), value, at: stored.stored_at.into() });
            }
            Got::Relayed { seq, subject } => {
                tracing::warn!(%subject, "skipping an entry a stream relayed");
                each(Entry::Relayed { seq });
            }
            Got::More | Got::End => {}
        })
        .await
    }

    /// The last message its writer put under each key matching `filter`, every one as of one stream sequence: batched
    /// direct gets of each key's last message (`multi_last`), for credentials allowed them ([`DirectKv::whole`]). A
    /// filter matching more keys than one such get may ([`MULTI_LAST_MAX`]) has its keys listed from the stream's info
    /// first (`STREAM.INFO`, which the credentials must allow too). A key whose last message a stream relayed reads as
    /// the last its writer put before, from that key's earlier messages alone. Fails when the bucket does not exist or
    /// when the server refuses the get or key listing.
    pub async fn lasts(&self, filter: &str) -> Result<LastPuts> {
        self.lasts_at(filter, None).await
    }

    /// [`DirectKv::lasts`] bounded to a stream sequence already read; later writes cannot change the snapshot.
    pub async fn lasts_through(&self, filter: &str, head: u64) -> Result<LastPuts> {
        if head == 0 {
            return Ok(LastPuts::default());
        }
        self.lasts_at(filter, Some(head)).await
    }

    async fn lasts_at(&self, filter: &str, head: Option<u64>) -> Result<LastPuts> {
        let (bucket, stream, prefix) = (&self.bucket, subject::kv_stream(&self.bucket), self.subject(""));
        let client = self.js.client();
        let inbox = client.new_inbox();
        #[expect(clippy::disallowed_methods, reason = "direct gets' answers, which the stream sends")]
        let mut replies =
            client.subscribe(inbox.clone()).await.with_context(|| format!("reading {filter} of {bucket}"))?;
        let wait = client.timeout().unwrap_or(REQUEST_WAIT);
        let mut read = Lasts::new(self.subject(filter));
        if let Some(head) = head {
            read = read.through(head);
        }
        let (mut messages, mut relayed) = (Vec::new(), Vec::new());
        let mut asked_again = false;
        while let Some(request) = read.request() {
            let payload = serde_json::to_vec(&request)?;
            let request = async_nats::Request::new().inbox(inbox.clone()).payload(payload.into());
            let sent = self.js.send_request(format!("DIRECT.GET.{stream}"), request).await;
            sent.with_context(|| format!("reading {filter} of {bucket}"))?;
            loop {
                let Ok(Some(msg)) = tokio::time::timeout(wait, replies.next()).await else {
                    bail!("no answer reading {filter} of {bucket} (`ants init` creates it)");
                };
                let status = msg.status;
                match read.take(relayed::message(msg)) {
                    Ok(LastGot::Stored(stored)) => {
                        let Some(key) = stored.subject.strip_prefix(prefix.as_str()) else { continue };
                        let operation = stored.headers.iter().find(|(name, _)| name == KV_OPERATION);
                        let deleted = operation.is_some_and(|(_, op)| DELETED.contains(&op.as_str()));
                        let value = (!deleted).then_some(stored.payload);
                        messages.push(KeyMessage { seq: stored.seq, key: key.to_owned(), value });
                    }
                    Ok(LastGot::Relayed { subject, .. }) => {
                        tracing::warn!(%subject, "reading past a last message a stream relayed onto the key");
                        relayed.extend(subject.strip_prefix(prefix.as_str()).map(str::to_owned));
                    }
                    Ok(LastGot::Ended) => break,
                    Ok(LastGot::TooMany) => {
                        let (subjects, upto) =
                            self.subjects(filter).await.with_context(|| format!("listing keys of {bucket}"))?;
                        read.listed(subjects, upto);
                        break;
                    }
                    Err(_) if status == Some(StatusCode::NO_RESPONDERS) => {
                        if !crate::bus::in_reach(&self.js).await {
                            return Err(crate::bus::OutOfReach)
                                .with_context(|| format!("reading {filter} of {bucket}"));
                        }
                        if asked_again {
                            bail!("there is no bucket {bucket}: `ants init` creates it");
                        }
                        // The hub may have come back in reach since: a stream that is there answers now.
                        asked_again = true;
                        break;
                    }
                    Err(e) => bail!("reading {filter} of {bucket}: {e}"),
                }
            }
        }
        let upto = read.upto().unwrap_or_default();
        for key in relayed {
            let mut last = None;
            self.each_stored_through(&key, Position::all(), Some(upto), &mut |got| {
                if let Got::Stored(stored) = got
                    && stored.seq <= upto
                {
                    let value = (!is_deleted(&headers_of(&stored))).then_some(stored.payload);
                    last = Some(KeyMessage { seq: stored.seq, key: key.clone(), value });
                }
            })
            .await?;
            messages.extend(last);
        }
        messages.sort_unstable_by_key(|m| m.seq);
        Ok(LastPuts { messages, upto })
    }

    /// The keys' subjects of the stream matching `filter` that hold a message, from the stream's info, with the
    /// stream's last sequence they were listed at.
    async fn subjects(&self, filter: &str) -> Result<(Vec<String>, u64)> {
        let info = format!("STREAM.INFO.{}", subject::kv_stream(&self.bucket));
        let (mut subjects, mut upto) = (Vec::new(), None);
        loop {
            let request = serde_json::json!({ "subjects_filter": self.subject(filter), "offset": subjects.len() });
            let page = match self.js.request::<_, _, Response<SubjectsListed>>(info.clone(), &request).await? {
                Response::Ok(page) => page,
                Response::Err { error } => bail!("{error}"),
            };
            let total = page.total;
            upto = upto.or(Some(page.state.last_seq));
            let listed = page.subjects();
            let more = !listed.is_empty();
            subjects.extend(listed);
            if !more || subjects.len() >= total {
                return Ok((subjects, upto.unwrap_or_default()));
            }
        }
    }

    /// Hand `each` every message stored under the keys matching `filter`, oldest first, those a stream relayed
    /// among them: batched direct gets naming no subject ([`DirectKv::whole`]).
    async fn each_stored(&self, filter: &str, each: impl FnMut(Got)) -> Result<()> {
        self.each_stored_from(filter, Position::all(), each).await
    }

    /// [`DirectKv::each_stored`] from `at` on.
    async fn each_stored_from(&self, filter: &str, at: Position, mut each: impl FnMut(Got)) -> Result<()> {
        self.each_stored_through(filter, at, None, &mut each).await
    }

    async fn each_stored_through(
        &self,
        filter: &str,
        at: Position,
        through: Option<u64>,
        mut each: impl FnMut(Got),
    ) -> Result<()> {
        let bucket = &self.bucket;
        let mut gets = Gets::open(&self.js, &subject::kv_stream(bucket), self.subject(filter), at).await?;
        loop {
            match gets.next().await {
                Ok(Got::End) => return Ok(()),
                Ok(Got::More) => {}
                Ok(Got::Stored(stored)) if through.is_some_and(|through| stored.seq > through) => return Ok(()),
                Ok(Got::Relayed { seq, .. }) if through.is_some_and(|through| seq > through) => return Ok(()),
                Ok(got) => each(got),
                Err(GetsError::Send(e)) => return Err(e).with_context(|| format!("reading {filter} of {bucket}")),
                Err(GetsError::OutOfReach(e)) => {
                    return Err(e).with_context(|| format!("reading {filter} of {bucket}"));
                }
                Err(GetsError::Unanswered) => {
                    bail!("no answer reading {filter} of {bucket} (`ants init` creates it)")
                }
                Err(GetsError::Status { status: StatusCode::NO_RESPONDERS, .. }) => {
                    bail!("there is no bucket {bucket}: `ants init` creates it")
                }
                Err(GetsError::Status { status, description }) => {
                    bail!("reading {filter} of {bucket}: answered {status} {description:?}")
                }
                Err(GetsError::Malformed(why)) => bail!(why),
            }
        }
    }

    fn subject(&self, key: &str) -> String {
        subject::kv(&self.bucket, key)
    }

    fn put_subject(&self, key: &str) -> String {
        format!("{}{}", self.api, self.subject(key))
    }
}

/// The last sequence the stream told refusing a publish that expected another.
fn reported_last(refused: &PublishError) -> Option<u64> {
    let refusal = std::error::Error::source(refused)?.downcast_ref::<jetstream::Error>()?;
    refusal.to_string().strip_prefix("wrong last sequence: ")?.split(' ').next()?.parse().ok()
}

/// The headers the writer of `stored` stored with it.
fn headers_of(stored: &Stored) -> HeaderMap {
    let mut headers = HeaderMap::new();
    for (name, value) in &stored.headers {
        headers.append(name.as_str(), value.as_str());
    }
    headers
}

fn is_deleted(headers: &HeaderMap) -> bool {
    headers.get(KV_OPERATION).is_some_and(|op| DELETED.contains(&op.as_str()))
}
