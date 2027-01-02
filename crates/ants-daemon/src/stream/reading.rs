//! Reading messages back from the ANTS stream, oldest first, up to the last one stored as the read starts.
//!
//! An ant's daemon reads through the ant's own reader consumer, named in its credentials with its filter pinned,
//! created for the read and deleted after it, one read at a time. The CLI with the ant's credentials reads through a
//! spare of that reader ([`spare_readers`]) taken by a strict create, so it never deletes a consumer the daemon or
//! another CLI read is reading through. A human gets the messages with no consumer, in batches of direct gets
//! (`$JS.API.DIRECT.GET.ANTS`), one request per batch, and so does an assistant, its daemon and the CLI with its
//! credentials alike, which hold no reader consumers but its dead letters' ([`ants_proto::Permissions::for_assistant`]).

use std::ops::ControlFlow;
use std::time::{Duration, SystemTime};

use ants_client::lasts::{LastGot, Lasts};
use ants_client::requests::{Position, Stored};
use ants_proto::{Envelope, Role, STREAM, UserId, Uuid, sent_reader, spare_readers, subject};
use anyhow::{Context as _, Result};
use async_nats::StatusCode;
use async_nats::jetstream::stream::{ConsumerCreateStrictError, ConsumerCreateStrictErrorKind};
use async_nats::jetstream::{self, consumer};
use futures::StreamExt as _;

use crate::bus::relayed::{self, Gets, GetsError, Got, Read};

/// How long a reader consumer left behind by an interrupted read lives on.
const INACTIVE: Duration = Duration::from_secs(30);
/// Messages asked for at once.
const BATCH: u64 = 256;
/// How often a read waiting for a spare reader tries them again, until those left behind are gone.
const SPARE_RETRY: Duration = Duration::from_millis(200);

/// How a user reads messages back from the stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reading {
    /// Through the user's own reader consumer, created for the read and deleted after it, so one read at a time: an
    /// ant's daemon, whose credentials may not get stream messages by sequence.
    Consumer,
    /// Through a free spare of the user's reader consumer ([`spare_readers`]), taken for the read and deleted after
    /// it: the CLI with an ant's credentials, while the ant's daemon reads through the reader itself.
    Spare,
    /// By getting the messages in batches of direct gets, with no consumer, so any number of reads at once: a
    /// human's, and an assistant's.
    Gets,
}

impl Reading {
    /// How the CLI with credentials in `role` reads, an assistant's when `assistant`.
    pub fn cli(role: Role, assistant: bool) -> Self {
        if role.is_human() || assistant { Self::Gets } else { Self::Spare }
    }

    /// How an ant's daemon reads through its own readers, an assistant's when `assistant`.
    pub fn daemon(assistant: bool) -> Self {
        if assistant { Self::Gets } else { Self::Consumer }
    }

    /// How a read beside the daemon's own reads of the same reader goes, the daemon reading as `self`: through a spare
    /// of the reader, unless by gets.
    #[must_use]
    pub fn beside(self) -> Self {
        if self == Self::Gets { Self::Gets } else { Self::Spare }
    }
}

/// Hand the messages stored on `filter` from `start` on (all, from a stream sequence or from a time), oldest first, to
/// `take` until it breaks, up to the last one stored as the read starts, read as `reading` says, through `reader` or
/// its spares for a consumer. `take` gets each message's stream sequence, the time it was stored, its subject and its
/// payload.
pub async fn read_back(
    js: &jetstream::Context,
    reader: &str,
    reading: Reading,
    filter: &str,
    start: consumer::DeliverPolicy,
    mut take: impl FnMut(u64, SystemTime, &str, &[u8]) -> ControlFlow<()>,
) -> Result<()> {
    read_back_messages(js, reader, reading, filter, start, |seq, stored, msg| {
        take(seq, stored, &msg.subject, &msg.payload)
    })
    .await
}

/// [`read_back`] bounded to a common stream sequence chosen by the caller for several filters.
pub async fn read_back_until(
    js: &jetstream::Context,
    filter: &str,
    start: consumer::DeliverPolicy,
    last: u64,
    mut take: impl FnMut(u64, SystemTime, &str, &[u8]) -> ControlFlow<()>,
) -> Result<()> {
    let at = match start {
        consumer::DeliverPolicy::All => Position::all(),
        consumer::DeliverPolicy::ByStartSequence { start_sequence } => Position::from_seq(start_sequence),
        consumer::DeliverPolicy::ByStartTime { start_time } => Position::since(SystemTime::from(start_time).into()),
        other => anyhow::bail!("reading from {other:?}"),
    };
    read_by_batches(
        js,
        filter,
        at,
        last,
        Now(|seq, stored, msg: async_nats::Message| take(seq, stored, &msg.subject, &msg.payload)),
        false,
    )
    .await
}

/// The last writer's message on each of `subjects`, as of one ANTS `head`, in batches rather than one get per
/// subject. A relayed last message is skipped, as in [`read_back_until`], in favor of the last writer's message before it.
pub async fn lasts_until(js: &jetstream::Context, subjects: Vec<String>, head: u64) -> Result<Vec<Stored>> {
    if subjects.is_empty() || head == 0 {
        return Ok(Vec::new());
    }
    let client = js.client();
    let inbox = client.new_inbox();
    #[expect(clippy::disallowed_methods, reason = "direct gets' answers, which the stream sends")]
    let mut replies = client.subscribe(inbox.clone()).await.context("reading ANTS last messages")?;
    let wait = client.timeout().unwrap_or(ants_client::requests::REQUEST_WAIT);
    let mut read = Lasts::new("");
    read.listed(subjects, head);
    let (mut stored, mut relayed) = (Vec::new(), Vec::new());
    while let Some(request) = read.request() {
        let payload = serde_json::to_vec(&request)?;
        let request = async_nats::Request::new().inbox(inbox.clone()).payload(payload.into());
        js.send_request(format!("DIRECT.GET.{STREAM}"), request).await.context("reading ANTS last messages")?;
        loop {
            let Ok(Some(message)) = tokio::time::timeout(wait, replies.next()).await else {
                anyhow::bail!("no answer reading ANTS last messages");
            };
            let status = message.status;
            match read.take(relayed::message(message)) {
                Ok(LastGot::Stored(message)) => stored.push(message),
                Ok(LastGot::Relayed { subject, .. }) => relayed.push(subject),
                Ok(LastGot::Ended) => break,
                Ok(LastGot::TooMany) => anyhow::bail!("too many ANTS subjects for a listed direct get"),
                Err(_) if status == Some(StatusCode::NO_RESPONDERS) => {
                    if !crate::bus::in_reach(js).await {
                        return Err(crate::bus::OutOfReach).context("reading ANTS last messages");
                    }
                    anyhow::bail!("no ANTS stream answering last messages");
                }
                Err(error) => return Err(error).context("reading ANTS last messages"),
            }
        }
    }
    for subject in relayed {
        let mut last = None;
        read_back_until(js, &subject, consumer::DeliverPolicy::All, head, |seq, at, subject, payload| {
            last = Some(Stored {
                seq,
                stored_at: at.into(),
                subject: subject.to_owned(),
                headers: Vec::new(),
                payload: payload.to_vec(),
            });
            ControlFlow::Continue(())
        })
        .await?;
        stored.extend(last);
    }
    stored.sort_unstable_by_key(|message| message.seq);
    Ok(stored)
}

/// [`read_back`], handing `take` each whole message, headers included, as it was published (with no reply subject).
pub async fn read_back_messages(
    js: &jetstream::Context,
    reader: &str,
    reading: Reading,
    filter: &str,
    start: consumer::DeliverPolicy,
    take: impl FnMut(u64, SystemTime, async_nats::Message) -> ControlFlow<()>,
) -> Result<()> {
    read_back_with(js, reader, reading, filter, start, Now(take)).await
}

/// [`read_back_messages`], awaiting `take` on each message before reading on, so it may look something up first.
pub async fn read_back_awaiting(
    js: &jetstream::Context,
    reader: &str,
    reading: Reading,
    filter: &str,
    start: consumer::DeliverPolicy,
    take: impl AsyncFnMut(u64, SystemTime, async_nats::Message) -> ControlFlow<()>,
) -> Result<()> {
    read_back_with(js, reader, reading, filter, start, Awaiting(take)).await
}

/// What a read hands each message to, its sequence and the time it was stored: the function of
/// [`read_back_messages`] ([`Now`]) or of [`read_back_awaiting`] ([`Awaiting`]).
trait Take {
    fn take(&mut self, seq: u64, stored: SystemTime, msg: async_nats::Message)
    -> impl Future<Output = ControlFlow<()>>;
}

/// A function taking each message at once. Its future borrows nothing, so a read through it stays `Send`.
struct Now<F>(F);

impl<F: FnMut(u64, SystemTime, async_nats::Message) -> ControlFlow<()>> Take for Now<F> {
    fn take(
        &mut self,
        seq: u64,
        stored: SystemTime,
        msg: async_nats::Message,
    ) -> impl Future<Output = ControlFlow<()>> {
        std::future::ready((self.0)(seq, stored, msg))
    }
}

/// An async function, awaited on each message.
struct Awaiting<F>(F);

impl<F: AsyncFnMut(u64, SystemTime, async_nats::Message) -> ControlFlow<()>> Take for Awaiting<F> {
    fn take(
        &mut self,
        seq: u64,
        stored: SystemTime,
        msg: async_nats::Message,
    ) -> impl Future<Output = ControlFlow<()>> {
        (self.0)(seq, stored, msg)
    }
}

async fn read_back_with(
    js: &jetstream::Context,
    reader: &str,
    reading: Reading,
    filter: &str,
    start: consumer::DeliverPolicy,
    take: impl Take,
) -> Result<()> {
    let config = reader_config(filter, start);
    let (name, consumer) = match reading {
        Reading::Gets => return read_by_gets(js, filter, start, take, false).await,
        Reading::Consumer => (reader.to_owned(), create_reader(js, STREAM, reader, config).await?),
        Reading::Spare => take_spare(js, reader, config).await?,
    };
    let read = read_through(&consumer, take, false).await;
    if let Err(e) = js.delete_consumer_from_stream(&name, STREAM).await {
        tracing::debug!(error = %e, consumer = name, "deleting the reader");
    }
    read
}

/// A reader consumer, or a spare of it, reading `filter` from `start` for a single read. Its state is kept in memory:
/// nats-server may hand a consumer created right after one of the same name was deleted the state that one left on
/// disk (a flush racing the delete), so a read would start where the deleted one stopped and get nothing.
fn reader_config(filter: &str, start: consumer::DeliverPolicy) -> consumer::pull::Config {
    consumer::pull::Config {
        filter_subject: filter.to_owned(),
        deliver_policy: start,
        ack_policy: consumer::AckPolicy::None,
        inactive_threshold: INACTIVE,
        memory_storage: true,
        ..Default::default()
    }
}

/// The stream sequence of the last message stored, read as `reading` says. An ant's credentials get no stream info
/// (it lists every subject stored), so its reader, or a spare of it, filtering `filter` is created to start after the
/// last message, and the sequence it delivered up to is that one's.
pub async fn last_sequence(js: &jetstream::Context, reader: &str, reading: Reading, filter: &str) -> Result<u64> {
    let config = reader_config(filter, consumer::DeliverPolicy::New);
    let (name, consumer) = match reading {
        Reading::Gets => {
            let stream = js.get_stream(STREAM).await.context("opening the ANTS stream")?;
            return Ok(stream.cached_info().state.last_sequence);
        }
        Reading::Consumer => (reader.to_owned(), create_reader(js, STREAM, reader, config).await?),
        Reading::Spare => take_spare(js, reader, config).await?,
    };
    let last = consumer.cached_info().delivered.stream_sequence;
    if let Err(e) = js.delete_consumer_from_stream(&name, STREAM).await {
        tracing::debug!(error = %e, consumer = name, "deleting the reader");
    }
    Ok(last)
}

/// The user's own consumer `reader` of `stream`, created with `config` for a single read. One left by an interrupted
/// read, which would carry on where it stopped, makes the strict create fail ([`single_read`]) and is deleted first. As
/// a rule none is left, and a delete before every create would fail each time.
pub(crate) async fn create_reader(
    js: &jetstream::Context,
    stream: &str,
    reader: &str,
    config: consumer::pull::Config,
) -> Result<consumer::PullConsumer, ConsumerCreateStrictError> {
    let config = consumer::pull::Config { name: Some(reader.to_owned()), ..single_read(config) };
    match js.create_consumer_strict_on_stream(config.clone(), stream).await {
        Err(e) if e.kind() == ConsumerCreateStrictErrorKind::AlreadyExists => {
            if let Err(e) = js.delete_consumer_from_stream(reader, stream).await {
                tracing::debug!(error = %e, consumer = reader, "deleting the reader an interrupted read left");
            }
            js.create_consumer_strict_on_stream(config, stream).await
        }
        created => created,
    }
}

/// `config` with a description no other read has: a strict create succeeds on a consumer that exists with the same
/// configuration, and so fails on one of any other read.
fn single_read(config: consumer::pull::Config) -> consumer::pull::Config {
    consumer::pull::Config { description: Some(format!("read {}", Uuid::now_v7())), ..config }
}

/// The first free spare of `reader`, created with `config`. A strict create fails on a spare of another read
/// ([`single_read`]), so no two reads ever share one. When all are taken, they are tried again until one left behind by
/// an interrupted read is gone.
async fn take_spare(
    js: &jetstream::Context,
    reader: &str,
    config: consumer::pull::Config,
) -> Result<(String, consumer::PullConsumer)> {
    let config = single_read(config);
    let deadline = tokio::time::Instant::now() + INACTIVE + INACTIVE / 2;
    loop {
        for name in spare_readers(reader) {
            let config = consumer::pull::Config { name: Some(name.clone()), ..config.clone() };
            match js.create_consumer_strict_on_stream(config, STREAM).await {
                Ok(consumer) => return Ok((name, consumer)),
                Err(e) if e.kind() == ConsumerCreateStrictErrorKind::AlreadyExists => {}
                Err(e) => return Err(e).with_context(|| format!("creating {name}")),
            }
        }
        if tokio::time::Instant::now() >= deadline {
            anyhow::bail!("every spare of {reader} stays in use");
        }
        tokio::time::sleep(SPARE_RETRY).await;
    }
}

/// Find an exact self-wake with the daemon's own permissions, bounded to one batch. Only a complete
/// read can prove absence. The wait declaration predates every publish of its wake.
pub(crate) async fn task_wake_stored(
    js: &jetstream::Context,
    reading: Reading,
    ant: &UserId,
    since: SystemTime,
    message: Uuid,
) -> Result<Option<SystemTime>> {
    let expected_subject = subject::inbox(ant, ant);
    let start = consumer::DeliverPolicy::ByStartTime { start_time: since.into() };
    let mut found = None;
    let take = Now(|_, stored, msg: async_nats::Message| {
        if msg.subject.as_str() == expected_subject
            && serde_json::from_slice::<Envelope>(&msg.payload).is_ok_and(|envelope| envelope.id == message)
        {
            found = Some(stored);
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    });
    if reading == Reading::Gets {
        read_by_gets(js, &expected_subject, start, take, true).await?;
        return Ok(found);
    }
    let _turn = super::history::sent_turn(reading).await;
    let reader = sent_reader(ant);
    let filter = subject::inbox_from(ant);
    let consumer = create_reader(js, STREAM, &reader, reader_config(&filter, start)).await?;
    let result = if consumer.cached_info().num_pending > BATCH {
        Err(anyhow::anyhow!("too many sent messages to verify the wake"))
    } else {
        tokio::time::timeout(Duration::from_secs(5), read_through(&consumer, take, true))
            .await
            .context("timed out verifying the wake in the stream")
            .and_then(|read| read)
    };
    if let Err(e) = js.delete_consumer_from_stream(&reader, STREAM).await {
        tracing::debug!(error = %e, consumer = reader, "deleting the wake reader");
    }
    result.map(|()| found)
}

async fn read_through(consumer: &consumer::PullConsumer, mut take: impl Take, complete: bool) -> Result<()> {
    let mut left = consumer.cached_info().num_pending;
    while left > 0 {
        let mut batch = consumer.fetch().max_messages(left.min(BATCH) as usize).messages().await?;
        let mut got = 0;
        while let Some(msg) = batch.next().await {
            let msg = msg.map_err(|e| anyhow::anyhow!(e))?;
            got += 1;
            let Ok(info) = msg.info() else {
                anyhow::ensure!(!complete, "a candidate wake had no stream metadata");
                continue;
            };
            let (seq, stored) = (info.stream_sequence, SystemTime::from(info.published));
            if relayed::stored_relayed(msg.headers.as_ref(), &msg.payload, Read::Consumer) {
                tracing::warn!(subject = %msg.subject, seq, "skipping a message a stream relayed");
                continue;
            }
            let msg = async_nats::Message { reply: None, ..msg.message };
            if take.take(seq, stored, msg).await.is_break() {
                return Ok(());
            }
        }
        if got == 0 {
            anyhow::ensure!(!complete, "the wake reader ended before its snapshot was exhausted");
            break;
        }
        left = left.saturating_sub(got);
    }
    Ok(())
}

async fn read_by_gets(
    js: &jetstream::Context,
    filter: &str,
    start: consumer::DeliverPolicy,
    take: impl Take,
    one_batch: bool,
) -> Result<()> {
    let at = match start {
        consumer::DeliverPolicy::All => Position::all(),
        consumer::DeliverPolicy::ByStartSequence { start_sequence } => Position::from_seq(start_sequence),
        consumer::DeliverPolicy::ByStartTime { start_time } => Position::since(SystemTime::from(start_time).into()),
        other => anyhow::bail!("reading from {other:?}"),
    };
    let stream = js.get_stream(STREAM).await.context("opening the ANTS stream")?;
    let last = stream.cached_info().state.last_sequence;
    read_by_batches(js, filter, at, last, take, one_batch).await
}

/// Read up to `last` by batched direct gets ([`Gets`]), each the request a human's client of any kind sends.
async fn read_by_batches(
    js: &jetstream::Context,
    filter: &str,
    at: Position,
    last: u64,
    mut take: impl Take,
    one_batch: bool,
) -> Result<()> {
    let mut gets = Gets::open(js, STREAM, filter, at).await?;
    while gets.at().seq <= last {
        let got = gets.next().await.map_err(|e| match e {
            GetsError::Send(e) => anyhow::anyhow!(e),
            GetsError::OutOfReach(e) => anyhow::anyhow!(e),
            GetsError::Unanswered => anyhow::anyhow!("no answer to a direct get of {STREAM}"),
            GetsError::Status { status, description } => {
                anyhow::anyhow!("a direct get of {STREAM} answered {status} {description:?}")
            }
            GetsError::Malformed(why) => anyhow::anyhow!(why),
        })?;
        let stored = match got {
            Got::End => return Ok(()),
            Got::More if one_batch => anyhow::bail!("too many messages to verify the wake"),
            Got::More => continue,
            Got::Relayed { seq, .. } if seq > last => return Ok(()),
            Got::Relayed { seq, subject } => {
                tracing::warn!(%subject, seq, "skipping a message a stream relayed");
                continue;
            }
            Got::Stored(stored) if stored.seq > last => return Ok(()),
            Got::Stored(stored) => stored,
        };
        let (sequence, stored_at) = (stored.seq, stored.stored_at.into());
        if take.take(sequence, stored_at, published(stored)).await.is_break() {
            return Ok(());
        }
    }
    Ok(())
}

/// `stored` as it was published, with the headers its writer stored and no reply subject.
fn published(stored: Stored) -> async_nats::Message {
    let mut headers = async_nats::HeaderMap::new();
    for (name, value) in &stored.headers {
        headers.append(name.as_str(), value.as_str());
    }
    let (subject, payload, headers) = (stored.subject.into(), stored.payload.into(), Some(headers));
    async_nats::Message { subject, reply: None, payload, headers, status: None, description: None, length: 0 }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ants_proto::{ThreadId, UserId, subject};
    use ants_test_support::NatsServer;

    async fn connect(server: &NatsServer) -> (async_nats::Client, jetstream::Context) {
        let client = async_nats::connect(&server.url).await.unwrap();
        (client.clone(), jetstream::new(client))
    }

    /// Every message `read` gets on `filter` from `start`, with its sequence.
    async fn read(
        js: &jetstream::Context,
        filter: &str,
        start: consumer::DeliverPolicy,
        mut until: impl FnMut(u64) -> bool,
    ) -> Vec<(u64, async_nats::Message)> {
        let mut got = Vec::new();
        read_back_messages(js, "", Reading::Gets, filter, start, |seq, _, msg| {
            got.push((seq, msg));
            if until(seq) { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }
        })
        .await
        .unwrap();
        got
    }

    /// Both the assistant and its uplink must be able to check a wake without creating a sent reader.
    #[tokio::test]
    async fn assistant_wake_recovery_uses_one_direct_batch() {
        use ants_proto::{LeafRole, Permissions};
        let ant: UserId = "pa".parse().unwrap();
        let human = "alice".parse().unwrap();
        let machine = "m1".parse().unwrap();
        let assistant = Permissions::for_assistant(&ant, &human);
        let leaf = Permissions::for_leaf(&machine, [(&ant, LeafRole::AssistantOf(&human))]);
        let user = |name: &str, rights: Permissions| {
            serde_json::json!({
                "user": name, "password": "test",
                "permissions": {"publish": rights.publish, "subscribe": rights.subscribe}
            })
        };
        let Some(server) = NatsServer::start_with(|_| {
            format!(
                "authorization {{ users: [{{user: writer, password: test}}, {}, {}] }}",
                user("assistant", assistant),
                user("leaf", leaf)
            )
        }) else {
            return;
        };
        let connect_as = async |name: &str| {
            jetstream::new(
                async_nats::ConnectOptions::with_user_and_password(name.to_owned(), "test".to_owned())
                    .custom_inbox_prefix(ants_proto::inbox_prefix(&ant))
                    .connect(&server.url)
                    .await
                    .unwrap(),
            )
        };
        let writer = connect_as("writer").await;
        writer.create_stream(crate::hub::stream_config()).await.unwrap();
        let wake = Envelope::new(ant.clone(), ant.clone(), "fired");
        let since = SystemTime::now() - Duration::from_secs(1);
        crate::bus::publish(&writer, &wake).await.unwrap();
        let missing = Envelope::new(ant.clone(), ant.clone(), "missing").id;
        let readers = [connect_as("assistant").await, connect_as("leaf").await];
        let reading = Reading::daemon(true);
        for js in &readers {
            assert!(task_wake_stored(js, reading, &ant, since, wake.id).await.unwrap().is_some());
            assert!(task_wake_stored(js, reading, &ant, since, missing).await.unwrap().is_none());
        }
        for _ in 0..ants_client::requests::DIRECT_BATCH {
            crate::bus::publish(&writer, &Envelope::new(ant.clone(), ant.clone(), "later")).await.unwrap();
        }
        for js in &readers {
            let error = task_wake_stored(js, reading, &ant, since, missing).await.unwrap_err();
            assert!(error.to_string().contains("too many messages"), "{error}");
        }
    }

    /// How many batched direct gets reach the stream.
    async fn count(client: &async_nats::Client) -> impl Fn() -> usize + use<> {
        let counts = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut direct = client.subscribe(format!("$JS.API.DIRECT.GET.{STREAM}")).await.unwrap();
        // A round trip, so the server has the subscription before another client's first request.
        jetstream::new(client.clone()).query_account().await.unwrap();
        let tally = counts.clone();
        tokio::spawn(async move {
            while direct.next().await.is_some() {
                tally.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        });
        move || counts.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// nats-server may hand a consumer the state a deleted one of the same name left on disk (its last flush racing
    /// the delete), as a spare taken right after another read deleted it can be: the read then starts where that one
    /// ended and gets nothing. Here the state such a reader left is put back by hand, so the next read finds it.
    #[tokio::test]
    async fn a_read_through_a_spare_ignores_the_state_a_deleted_one_left_behind() {
        let Some(server) = NatsServer::start() else { return };
        let (_client, js) = connect(&server).await;
        js.create_stream(crate::hub::stream_config()).await.unwrap();
        let thread: ThreadId = "t1".parse().unwrap();
        let notes = subject::notes(&thread, &"dev-a".parse::<UserId>().unwrap());
        for i in 0..3 {
            js.publish(notes.clone(), format!("n{i}").into()).await.unwrap().await.unwrap();
        }
        let reader = "reader-dev-a";
        let spare = spare_readers(reader).next().unwrap();
        let dir = server.dir().join(format!("js/jetstream/$G/streams/{STREAM}/obs/{spare}"));
        let state = dir.join("o.dat");

        // A spare stored on disk as nats-server stores consumers by default, read to the end and flushed.
        let config = consumer::pull::Config {
            name: Some(spare.clone()),
            filter_subject: notes.clone(),
            ack_policy: consumer::AckPolicy::None,
            ..Default::default()
        };
        let old: consumer::PullConsumer = js.create_consumer_on_stream(config, STREAM).await.unwrap();
        let started = std::fs::read(&state).unwrap();
        assert_eq!(old.fetch().max_messages(3).messages().await.unwrap().count().await, 3);
        ants_test_support::eventually_every(
            Duration::from_millis(5),
            Duration::from_secs(5),
            "the read state to be flushed",
            async || std::fs::read(&state).unwrap() != started,
        )
        .await;
        let left: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|entry| {
                let path = entry.unwrap().path();
                (path.clone(), std::fs::read(path).unwrap())
            })
            .collect();
        js.delete_consumer_from_stream(&spare, STREAM).await.unwrap();
        std::fs::create_dir_all(&dir).unwrap();
        for (path, bytes) in left {
            std::fs::write(path, bytes).unwrap();
        }

        let mut got = Vec::new();
        read_back(&js, reader, Reading::Spare, &notes, consumer::DeliverPolicy::All, |_, _, _, payload| {
            got.push(String::from_utf8(payload.to_vec()).unwrap());
            ControlFlow::Continue(())
        })
        .await
        .unwrap();
        assert_eq!(got, ["n0", "n1", "n2"]);
    }

    /// Reading through the user's own reader fails no request, so the server's count of API errors tells of faults, and
    /// a reader an interrupted read left is replaced, as it would carry on where it stopped.
    #[tokio::test]
    async fn a_read_through_the_own_reader_fails_no_request_and_replaces_one_left_behind() {
        let Some(server) = NatsServer::start() else { return };
        let (_client, js) = connect(&server).await;
        js.create_stream(crate::hub::stream_config()).await.unwrap();
        let (dev_a, dev_b): (UserId, UserId) = ("dev-a".parse().unwrap(), "dev-b".parse().unwrap());
        let thread: ThreadId = "t1".parse().unwrap();
        let notes = subject::notes(&thread, &dev_a);
        for i in 0..3 {
            js.publish(notes.clone(), format!("n{i}").into()).await.unwrap().await.unwrap();
        }
        let (reader, all) = ("reader-dev-a", consumer::DeliverPolicy::All);
        let read = async || {
            let mut got = Vec::new();
            read_back(&js, reader, Reading::Consumer, &notes, all, |_, _, _, payload| {
                got.push(String::from_utf8(payload.to_vec()).unwrap());
                ControlFlow::Continue(())
            })
            .await
            .unwrap();
            got
        };
        let last = async || last_sequence(&js, reader, Reading::Consumer, &notes).await.unwrap();

        let reads = Box::pin(async { (read().await, last().await, read().await) });
        let (got, failing) = crate::test_support::failing_requests(&js, reads).await;
        assert_eq!(got, (vec!["n0".into(), "n1".into(), "n2".into()], 3, vec!["n0".into(), "n1".into(), "n2".into()]));
        assert_eq!(failing, Vec::<String>::new());

        let interrupted = async |filter: &str, taken: usize| {
            let left = create_reader(&js, STREAM, reader, reader_config(filter, all)).await.unwrap();
            assert_eq!(left.fetch().max_messages(taken).messages().await.unwrap().count().await, taken);
        };
        interrupted(&notes, 2).await;
        assert_eq!(read().await, ["n0", "n1", "n2"], "from the start");
        interrupted(&notes, 2).await;
        assert_eq!(last().await, 3);
        interrupted(&subject::notes(&thread, &dev_b), 0).await;
        assert_eq!(read().await, ["n0", "n1", "n2"], "of its own filter");
    }

    #[tokio::test]
    async fn a_human_reads_thousands_of_messages_in_batches() {
        let Some(server) = NatsServer::start() else { return };
        let (watcher, js) = connect(&server).await;
        js.create_stream(crate::hub::stream_config()).await.unwrap();
        let (human, dev_a): (UserId, UserId) = ("human".parse().unwrap(), "dev-a".parse().unwrap());
        let thread: ThreadId = "t1".parse().unwrap();
        let (to_human, notes) = (subject::inbox(&human, &dev_a), subject::notes(&thread, &dev_a));
        // 1500 messages to the human among as many notes, the first ones before a moment to read from.
        let mut sent = Vec::new();
        let mut moment = None;
        for i in 0..3000u32 {
            let (to, payload) = if i % 2 == 0 { (&to_human, format!("m{i}")) } else { (&notes, format!("n{i}")) };
            let mut headers = async_nats::HeaderMap::new();
            headers.insert(async_nats::header::NATS_MESSAGE_ID, format!("id-{i}").as_str());
            let ack = js.publish_with_headers(to.clone(), headers, payload.clone().into()).await.unwrap();
            let ack = ack.await.unwrap();
            let seq = ack.sequence;
            if i == 1000 {
                // The stream's own time of the first message to read from, as its clock is not the test's.
                let stream = js.get_stream(ack.stream).await.unwrap();
                moment = Some(SystemTime::from(stream.get_raw_message(seq).await.unwrap().time));
            }
            if to == &to_human {
                sent.push((seq, payload));
            }
        }
        let all = consumer::DeliverPolicy::All;
        let filter = subject::inbox_of(&human);
        let body = |got: &[(u64, async_nats::Message)]| -> Vec<(u64, String)> {
            got.iter().map(|(seq, msg)| (*seq, String::from_utf8(msg.payload.to_vec()).unwrap())).collect()
        };

        let (_client, new) = connect(&server).await;
        let requests = count(&watcher).await;
        let got = read(&new, &filter, all, |_| false).await;
        assert_eq!(body(&got), sent);
        let (seq, first) = &got[0];
        let headers = first.headers.as_ref().unwrap();
        assert_eq!(first.subject.as_str(), to_human);
        assert_eq!(headers.get(async_nats::header::NATS_MESSAGE_ID).unwrap().as_str(), "id-0", "at {seq}");
        let names: Vec<&str> = headers.iter().map(|(name, _)| name.as_ref()).collect();
        assert_eq!(names, ["Nats-Msg-Id"], "as published");
        let batches = sent.len().div_ceil(ants_client::requests::DIRECT_BATCH);
        ants_test_support::eventually_every(
            Duration::from_millis(5),
            Duration::from_secs(5),
            "the requests to be seen",
            async || requests() >= batches,
        )
        .await;
        // No sign of a request not made: a real wait for one more to show.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(requests(), batches, "one request per batch");

        // From a sequence, from a time, and up to where the taker stops.
        let from = consumer::DeliverPolicy::ByStartSequence { start_sequence: sent[700].0 };
        assert_eq!(body(&read(&new, &filter, from, |_| false).await), sent[700..]);
        let since = consumer::DeliverPolicy::ByStartTime { start_time: moment.unwrap().into() };
        assert_eq!(body(&read(&new, &filter, since, |_| false).await), sent[500..]);
        let stop = sent[300].0;
        assert_eq!(body(&read(&new, &filter, all, |seq| seq == stop).await), sent[..=300]);
        let nothing = consumer::DeliverPolicy::ByStartSequence { start_sequence: sent.last().unwrap().0 + 1 };
        assert!(read(&new, &filter, nothing, |_| false).await.is_empty());
    }
}
