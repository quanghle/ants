//! Tests of the inbox loop of one ant: the fixtures running a daemon against nats-server with a fake harness, and its
//! behaviours, one submodule each.

use std::collections::HashMap;
#[cfg(unix)]
use std::path::PathBuf;
use std::sync::Arc;

use ants_proto::{
    Attachment, AttachmentHandle, ChannelEntry, ChannelId, ChannelPost, DEFAULT_TURN_BUDGET, EscalationReason, Hold,
    Humans, JsDomain, LimitKind, NoticeKind, Pick, PromptEnd, QueueRequest, QueuedMessage, Role, State, StatusEvent,
    StatusUpdate, ThreadId, Uuid, WEBHOOK_ALLOW,
};
use ants_test_support::{NatsServer as Server, eventually_every, free_port};
use async_nats::jetstream::consumer::PullConsumer;
use futures::stream::StreamExt as _;
use rmcp::model::CallToolResult;
use tokio::sync::Semaphore;
use tokio::time::timeout;

use super::delivery::reply_id;
use super::prompt::text::prompt_text;
use super::window::Window;
use super::*;
use crate::admin::restart::Restarted;
use crate::channel;
use crate::delivery::attempts::Reply;
use crate::delivery::dead;
use crate::escalation::{self, Chain};
use crate::limits::caps::Caps;
use crate::pause;
use crate::permission::PermissionPolicy;
use crate::pool::fake;
use crate::sync::MutexExt as _;
use crate::worktrees::Worktrees;

mod admission;
#[cfg(unix)]
mod attempts;
mod control;
mod delivery;
mod escalations;
mod handling;
mod holds;
mod lost;
mod outbox;
#[cfg(unix)]
mod own_turns;
mod prompt;
mod queue;
mod served;
mod steps;
mod store;

/// How long a test waits for what it expects; generous, as the full suite loads the machine, and an expected arrival
/// ends the wait.
const WAIT: Duration = Duration::from_secs(20);
/// How long a test lets pass to see that something does not happen: nothing marks a message the daemon looked at and
/// left alone, so the wait is real, and a test shows first with what it can observe that the message reached the daemon.
const QUIET: Duration = Duration::from_millis(100);
const IDLE: Duration = Duration::from_secs(60);
/// The window of each consumer the inbox serves ([`Window`]), before it widens.
const IN_HAND: i64 = 4;

/// A fake ACP launch that can enforce a trail gate without requiring a session mode the fake does not advertise.
fn gated_fake(launch: crate::harness::Launch) -> crate::harness::Launch {
    let table = "[harnesses.wake-test]\ncommand = \"fake\"\ngate = { args = [\"--ask\"] }";
    let definitions = crate::harness::parse_definitions(table).unwrap();
    let harness = crate::harness::Harnesses::builtin().define(definitions).unwrap().get("wake-test").unwrap();
    assert!(harness.enforces_trail_gate());
    launch.with_harness(harness)
}

async fn until_wake_started(progress: &crate::tasks::wake_progress::Progress, id: &str) -> ants_proto::WakeRecord {
    eventually_every(Duration::from_millis(10), WAIT, "the wake has a durable start receipt", async || {
        progress.get(id).await.unwrap().is_some_and(|wake| wake.started_at.is_some())
    })
    .await;
    progress.get(id).await.unwrap().unwrap()
}

/// Observe a retry diagnostic on this test's current-thread runtime, including spawned tasks.
fn observe_retry(
    target: &'static str,
    message: &'static str,
    error_prefix: Option<&'static str>,
) -> (tracing::subscriber::DefaultGuard, Arc<tokio::sync::Notify>) {
    use tracing::field::{Field, Visit};
    use tracing_subscriber::prelude::*;
    use tracing_subscriber::{Layer, layer::Context};

    struct Retry {
        target: &'static str,
        message: &'static str,
        error_prefix: Option<&'static str>,
        seen: Arc<tokio::sync::Notify>,
    }

    impl<S: tracing::Subscriber> Layer<S> for Retry {
        fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
            if event.metadata().target() == self.target {
                let mut fields = Fields { retry: self, message: false, error: self.error_prefix.is_none() };
                event.record(&mut fields);
                if fields.message && fields.error {
                    self.seen.notify_one();
                }
            }
        }
    }

    struct Fields<'a> {
        retry: &'a Retry,
        message: bool,
        error: bool,
    }

    impl Visit for Fields<'_> {
        fn record_str(&mut self, field: &Field, value: &str) {
            match field.name() {
                "message" => self.message = value == self.retry.message,
                "error" if let Some(prefix) = self.retry.error_prefix => self.error = value.starts_with(prefix),
                _ => {}
            }
        }

        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            if matches!(field.name(), "message" | "error") {
                self.record_str(field, &format!("{value:?}"));
            }
        }
    }

    let seen = Arc::new(tokio::sync::Notify::new());
    let subscriber = tracing_subscriber::registry().with(Retry { target, message, error_prefix, seen: seen.clone() });
    (ants_test_support::capture_logs(subscriber), seen)
}

/// dev-a's side of a server: it serves its inbox, and the human sends to it.
struct Bus {
    _server: Server,
    client: async_nats::Client,
    js: jetstream::Context,
    stream: jetstream::stream::Stream,
    marks: Marks,
    markers: crate::records::direct_kv::DirectKv,
    dev: UserId,
    limits: PromptLimits,
    ledger: Arc<Ledger>,
    /// dev-a's escalation chain.
    chain: Chain,
    workload: Arc<colony::Workload>,
    /// dev-a's counters, this bus's own.
    metrics: Arc<crate::monitoring::metrics::Ant>,
    pause: crate::pause::Pause,
    mcp: Option<Mcp>,
    /// The ant's identity record; none: it cannot be read.
    identity: Option<crate::profile::identity::Identity>,
    channels: jetstream::kv::Store,
    threads: Threads,
    colony: Colony,
    humans: Registry,
    redactor: Redactor,
    publisher: Option<crate::publish::Publisher>,
    restarts: Restarts,
    /// The bus's account whose assistants' records the daemon takes; none: no record is taken.
    account: Option<String>,
    /// How long a failed message waits for its redelivery.
    retry_delay: Duration,
    /// How often the messages the hub refused or did not answer are tried again.
    store_every: Duration,
    rate_backoff: ratelimit::Backoff,
    quota_backoff: ratelimit::Backoff,
    model_backoff: ratelimit::Backoff,
    /// How long a model not available holds the messages before a human is told that it lasts.
    model_escalate_after: Duration,
    lifecycle: Option<crate::provider::events::Lifecycle>,
    /// Built-in sense, for an ant using it.
    sense: Option<crate::sense::Sense>,
    builtin: Option<ants_proto::BuiltinAnt>,
    /// The trails dev-a conducts ([`Bus::conduct`]); none: it conducts none.
    trails: Option<crate::trail::Trails>,
    cancels: super::Cancels,
    /// The turns of their own dev-a's harnesses run, sent through [`Bus::own_turns_sink`].
    own_turns: super::own_turn::OwnTurns,
    /// Where the ends of dev-a's turns and sessions are told, for its attempts; none: dropped.
    attempts: crate::tasks::attempts::Events,
    tasks: Option<crate::tasks::Stores>,
    /// Whether the attempts held as dev-a's daemon started are settled; settled from the start by default.
    takeover: crate::tasks::attempts::lost::Settled,
}

impl Bus {
    /// The bus, and the replies to the human.
    async fn start() -> Option<(Self, async_nats::Subscriber)> {
        let server = Server::start()?;
        let url = server.url.clone();
        Some(Self::connect(server, &url, None).await)
    }

    /// dev-a's side of `server`, connected through `url`, with the hub's JetStream in `js_domain`.
    async fn connect(server: Server, url: &str, js_domain: Option<&JsDomain>) -> (Self, async_nats::Subscriber) {
        let dev: UserId = "dev-a".parse().unwrap();
        let (client, js) = bus::connect(url, None, js_domain, &dev, "test").await.unwrap();
        let stream = bus::ensure_stream(&js).await.unwrap();
        let markers = bus::ensure_attempts(&js, js_domain, &dev).await.unwrap();
        let marks = Marks::new(markers.clone(), &dev, &server.dir().join("dev-a"));
        let replies = client.subscribe(subject::inbox_of(&ants_test_support::human())).await.unwrap();
        client.flush().await.unwrap();
        let ledger = Arc::new(Ledger::memory(dev.clone(), Caps::default()));
        let limits = PromptLimits::default();
        let workload = Arc::new(colony::Workload::default());
        let channels = bus::ensure_channels(&js).await.unwrap();
        // As `ants init` makes it: a daemon reads every sender's webhook marker there.
        js.create_key_value(crate::hub::webhooks_config()).await.unwrap();
        // Before any post: a new channel consumer starts at the posts stored from then on.
        let posts = bus::open_stream(&js, &dev).await.unwrap();
        bus::chan_consumer(&posts, &dev, ACK_WAIT, MAX_DELIVER, 4, None).await.unwrap();
        let threads = Threads::new(js.clone(), dev.clone(), bus::ensure_sessions(&js, js_domain, &dev).await.unwrap());
        let colony = crate::mcp::jetstream_colony(js.clone());
        let bus = Self {
            _server: server,
            client,
            js,
            stream,
            marks,
            markers,
            dev,
            limits,
            ledger,
            chain: Chain::default(),
            workload,
            metrics: Arc::default(),
            pause: crate::pause::Pause::new(false),
            mcp: None,
            identity: None,
            channels,
            threads,
            colony,
            humans: Registry::new(ants_test_support::human()),
            redactor: Redactor::default(),
            publisher: None,
            restarts: Restarts::default(),
            account: None,
            retry_delay: Duration::from_millis(300),
            store_every: STORE_EVERY,
            rate_backoff: ratelimit::Backoff { first: Duration::from_millis(100), max: Duration::from_millis(300) },
            quota_backoff: ratelimit::Backoff { first: Duration::from_millis(200), max: Duration::from_millis(400) },
            model_backoff: ratelimit::Backoff { first: Duration::from_millis(100), max: Duration::from_millis(300) },
            model_escalate_after: Duration::from_hours(1),
            lifecycle: None,
            sense: None,
            builtin: None,
            trails: None,
            cancels: super::Cancels::default(),
            own_turns: super::own_turn::OwnTurns::default(),
            attempts: crate::tasks::attempts::Events::default(),
            tasks: None,
            takeover: crate::tasks::attempts::lost::Settled::default(),
        };
        (bus, replies)
    }

    /// Have dev-a use built-in sense keeping its data in its home, linked to the test server as over a host
    /// connection, until the guard drops.
    fn keep_sense(&mut self) -> crate::sense::Hosting {
        let sense = crate::sense::Sense::new(crate::provider::wake::Wakers::default());
        sense.serve(&self.dev, &self._server.dir().join("dev-a"), None);
        sense.identify(&self.dev, None);
        let hosting = sense.hosting();
        let machine = ants_proto::Machine::from_hostname("test-machine");
        hosting.up(crate::sense::Link::new(self.js.clone(), None, Vec::new(), machine));
        self.sense = Some(sense);
        hosting
    }

    /// Have dev-a conduct trails, sending nothing of its own.
    async fn conduct(&mut self) -> crate::trail::Trails {
        self.conduct_with(Arc::new(|_| Box::pin(async { Ok(()) }))).await
    }

    async fn conduct_with(&mut self, outbox: crate::mcp::Outbox) -> crate::trail::Trails {
        let configs = [
            crate::hub::trails_config(),
            crate::hub::trail_runs_config(),
            crate::hub::trail_tips_config(),
            crate::hub::trail_ratings_config(),
            crate::hub::trail_map_config(),
        ];
        for config in configs {
            self.js.get_or_create_stream(config).await.unwrap();
        }
        let conducting = crate::trail::Conducting {
            js: self.js.clone(),
            js_domain: None,
            client: self.client.clone(),
            ant: self.dev.clone(),
            worker: std::path::PathBuf::from("ants"),
            trails_dir: None,
            saves: crate::trail::SaveThrough::Bucket,
            humans: self.humans.clone(),
            colony: self.colony.clone(),
            outbox,
            attempts: self.markers.clone(),
            workers: crate::trail::DEFAULT_WORKERS,
            notes: Arc::new(crate::stream::notes::JetStreamNotes::new(self.js.clone(), self.dev.clone())),
            pause: self.pause.clone(),
        };
        let trails = crate::trail::Trails::new(conducting).await.unwrap();
        trails.with_cancels(self.cancels.clone());
        self.trails = Some(trails.clone());
        trails
    }

    /// Where a launch's sessions hand the turns they run of their own, sent as dev-a on their thread.
    #[cfg(unix)]
    fn own_turns_sink(&self) -> crate::harness::OwnTurns {
        let owners = crate::records::owners::Owners::new(self.js.clone());
        let outbox = crate::mcp::jetstream_outbox(self.js.clone());
        self.own_turns.sink(self.dev.clone(), outbox, owners)
    }

    /// Send `text` from the human, returning the envelope and its stream sequence.
    async fn send(&self, thread: &ThreadId, text: &str) -> (Envelope, u64) {
        self.send_from(ants_test_support::human(), thread, text).await
    }

    /// Send `text` from ant dev-b, marked to wait its turn rather than steer the prompt running on the thread.
    async fn send_ant(&self, thread: &ThreadId, text: &str) -> (Envelope, u64) {
        let envelope = Envelope::on_thread(thread.clone(), "dev-b".parse().unwrap(), self.dev.clone(), text);
        let envelope = Envelope { queue: true, ..envelope };
        let seq = bus::publish_json(&self.js, envelope.subject(), &envelope, None).await.unwrap();
        (envelope, seq)
    }

    /// Send `text` from ant dev-b, steering the prompt running on the thread.
    async fn send_ant_steering(&self, thread: &ThreadId, text: &str) -> (Envelope, u64) {
        let envelope = Envelope::on_thread(thread.clone(), "dev-b".parse().unwrap(), self.dev.clone(), text);
        let seq = bus::publish_json(&self.js, envelope.subject(), &envelope, None).await.unwrap();
        (envelope, seq)
    }

    async fn replies(&self) -> async_nats::Subscriber {
        let replies = self.client.subscribe(subject::inbox_from(&self.dev)).await.unwrap();
        self.client.flush().await.unwrap();
        replies
    }

    async fn send_from(&self, from: UserId, thread: &ThreadId, text: &str) -> (Envelope, u64) {
        let envelope = Envelope::on_thread(thread.clone(), from, self.dev.clone(), text);
        let seq = bus::publish_json(&self.js, envelope.subject(), &envelope, None).await.unwrap();
        (envelope, seq)
    }

    /// Publish `ant` in the colony with `escalate_to` as its chain.
    async fn put_colony(&self, ant: &UserId, escalate_to: &[UserId]) {
        self.put_colony_with(ant, |entry| entry.escalate_to = escalate_to.to_vec()).await;
    }

    /// Publish `ant` in the colony, live, its entry as `set` makes it.
    async fn put_colony_with(&self, ant: &UserId, set: impl FnOnce(&mut ants_proto::ColonyEntry)) {
        let colony = bus::ensure_colony(&self.js, ants_proto::COLONY_TTL).await.unwrap();
        let mut entry = ants_test_support::colony_entry(ant.as_str(), "m");
        set(&mut entry);
        colony.put(entry.key(), serde_json::to_vec(&entry).unwrap().into()).await.unwrap();
    }

    /// Publish `text` from `from` on `thread` with no turns left, carrying `escalation`.
    async fn send_spent(
        &self,
        from: &UserId,
        thread: &ThreadId,
        text: &str,
        escalation: Option<&ants_proto::Escalation>,
    ) {
        let mut envelope = Envelope::on_thread(thread.clone(), from.clone(), self.dev.clone(), text)
            .with_escalation(escalation.cloned());
        envelope.turn_budget = 0;
        bus::publish_json(&self.js, envelope.subject(), &envelope, None).await.unwrap();
    }

    async fn marked(&self, seq: u64) -> bool {
        self.markers
            .get(ants_proto::attempt_key(&self.dev, ants_proto::LogSeq::of_stream(seq)))
            .await
            .unwrap()
            .is_some()
    }

    /// Until the message at `seq` has no attempt marker: a held message is marked while each try runs and unmarked
    /// when the limit turns it away, so a held message spends no attempt when it is unmarked between tries.
    async fn until_unmarked(&self, seq: u64) {
        eventually_every(Duration::from_millis(10), WAIT, "no attempt is recorded", async || !self.marked(seq).await)
            .await;
    }

    /// Serve the inbox until a permit is added to `ctrl_c` (twice to stop mid-prompt).
    async fn serve(&self, pool: &Pool, ctrl_c: &Arc<Semaphore>) {
        Box::pin(self.serve_timed(pool, ctrl_c, PROGRESS_EVERY, ACK_WAIT)).await;
    }

    async fn serve_timed(&self, pool: &Pool, ctrl_c: &Arc<Semaphore>, progress_every: Duration, ack_wait: Duration) {
        Box::pin(self.serve_leaving(pool, ctrl_c, progress_every, ack_wait, std::future::ready(()))).await;
    }

    /// Serve as [`Bus::serve_timed`] does, `leave` run once the first stop takes no more messages, as the stop note is.
    async fn serve_leaving(
        &self,
        pool: &Pool,
        ctrl_c: &Arc<Semaphore>,
        progress_every: Duration,
        ack_wait: Duration,
        leave: impl Future<Output = ()>,
    ) {
        let stream = self.js.get_stream_no_info(ants_proto::STREAM).await.unwrap();
        let window = Window::new(stream, self.dev.clone(), ack_wait, IN_HAND).keeping(self.identity.as_ref());
        let open = async || window.open(true).await;
        let messages = Box::pin(pause::pausable(self.pause.subscribe(), None, open));
        let channels = Channels::watch(self.channels.clone()).await.unwrap();
        let escalator = self.escalator();
        let notes = crate::stream::notes::JetStreamNotes::new(self.js.clone(), self.dev.clone());
        let home = self._server.dir().join("dev-a");
        let wake_progress = crate::tasks::wake_progress::Progress::new(self.markers.clone(), self.dev.clone());
        let inbox = Inbox {
            client: &self.client,
            js: &self.js,
            ant: &self.dev,
            window: &window,
            settings: InboxSettings {
                builtin: self.builtin,
                pause: &self.pause,
                drift: &crate::profile::shared::Drift::default(),
                limits: self.limits,
                home: &home,
            },
            reading: crate::stream::reading::Reading::Consumer,
            machine: "test-machine",
            pool,
            running: Running { cancels: self.cancels.clone(), ..Running::default() },
            restarts: &self.restarts,
            marks: &self.marks,
            wake_progress: Some(&wake_progress),
            mcp: self.mcp.as_ref(),
            approvals: None,
            publisher: self.publisher.as_ref(),
            redactor: &self.redactor,
            workload: &self.workload,
            metrics: self.metrics.clone(),
            ledger: &self.ledger,
            escalator: &escalator,
            notes: &notes,
            threads: &self.threads,
            colony: &self.colony,
            humans: &self.humans,
            behalf: Records::new(self.js.clone(), None, self.account.clone()),
            pacing: Pacing {
                retry_delay: self.retry_delay,
                progress_every,
                timeline_every: Duration::from_millis(300),
                sign_in_every: Duration::from_millis(300),
                backoffs: Backoffs {
                    rate_limit: self.rate_backoff,
                    quota: self.quota_backoff,
                    model: self.model_backoff,
                    model_escalate_after: self.model_escalate_after,
                },
                fallback_retry: Duration::from_millis(300),
                store_every: self.store_every,
                worktree_wait_max: Duration::from_secs(1),
            },
            holds: super::holds::Holds { own_turns: self.own_turns.clone(), ..super::holds::Holds::default() },
            provider: Provider {
                identity: self.identity.as_ref(),
                lifecycle: self.lifecycle.as_ref(),
                sense: self.sense.as_ref(),
            },
            trails: self.trails.clone(),
            teams: crate::teams::open(&self.js, None).await.ok(),
            tasks: match &self.tasks {
                Some(stores) => Some(stores.clone()),
                None => crate::tasks::Stores::served(&self.js, None, &self.dev).await,
            },
            keeping: Some(crate::tasks::keeper::Keeping::local(self.client.clone(), self.js.clone(), None)),
            attempts: self.attempts.clone(),
            takeover: self.takeover.clone(),
        };
        let stop = || {
            let ctrl_c = ctrl_c.clone();
            async move { ctrl_c.acquire().await.unwrap().forget() }
        };
        tokio::select! {
            () = inbox.serve(messages, channels, IDLE, stop, leave) => {}
            () = wake_progress.persist_starts() => {}
            () = escalator.deadlines() => {}
            () = inbox.hear_cancels() => {}
            () = inbox.hear_restarts() => {}
            () = inbox.hear_clones() => {}
            () = inbox.hear_mcp() => {}
        }
    }

    fn escalator(&self) -> Escalator {
        let send = escalation::jetstream_sender(self.js.clone());
        let (dev, chain, colony, humans) = (&self.dev, &self.chain, &self.colony, &self.humans);
        Escalator::new(dev.clone(), chain.clone(), colony.clone(), humans.clone(), self.ledger.clone(), send)
            .with_notes(escalation::jetstream_notes_sender(self.js.clone()))
            .with_teams(escalation::jetstream_teams(self.js.clone(), None))
    }

    async fn until_acked(&self, seq: u64) {
        self.until_acked_by(&ants_proto::inbox_consumer(&self.dev), seq).await;
    }

    /// Until the channel posts up to stream sequence `seq` are acked.
    async fn until_posts_acked(&self, seq: u64) {
        self.until_acked_by(&ants_proto::chan_consumer(&self.dev), seq).await;
    }

    async fn until_acked_by(&self, name: &str, seq: u64) {
        eventually_every(Duration::from_millis(20), WAIT, "no ack", async || {
            // The consumer may not be there yet.
            match self.stream.get_consumer::<jetstream::consumer::pull::Config>(name).await {
                Ok(mut consumer) => consumer.info().await.unwrap().ack_floor.stream_sequence >= seq,
                Err(_) => false,
            }
        })
        .await;
    }

    async fn unacked(&self) -> usize {
        self.consumer().await.num_ack_pending
    }

    /// Channel `name` with `members`, and its posts by dev-a.
    async fn channel(&self, name: &str, members: &[&str]) -> (ChannelId, async_nats::Subscriber) {
        let mut entry = ChannelEntry::new(name.parse().unwrap());
        for member in members {
            entry.add_member(member.parse().unwrap());
        }
        self.channels.put(entry.key(), serde_json::to_vec(&entry).unwrap().into()).await.unwrap();
        let posts = self.client.subscribe(subject::chan(&entry.channel, &self.dev)).await.unwrap();
        self.client.flush().await.unwrap();
        (entry.channel, posts)
    }

    /// Store `post` on `subject`, returning its stream sequence.
    async fn post_on(&self, subject: String, post: &ChannelPost) -> u64 {
        bus::publish_json(&self.js, subject, post, None).await.unwrap()
    }

    async fn post(&self, post: &ChannelPost) -> u64 {
        self.post_on(post.subject(), post).await
    }

    /// How many messages the stream keeps on `subject`.
    async fn stored(&self, subject: &str) -> usize {
        use futures::TryStreamExt as _;
        let subjects = self.stream.info_with_subjects(subject).await.unwrap();
        subjects.try_fold(0, |n, (_, count)| async move { Ok(n + count) }).await.unwrap()
    }

    /// Until `n` messages are in the daemon's hand, delivered and not yet acked.
    async fn until_in_hand(&self, n: usize) {
        let name = ants_proto::inbox_consumer(&self.dev);
        eventually_every(Duration::from_millis(20), WAIT, "the messages to come in hand", async || {
            // The consumer may not be there yet.
            match self.stream.get_consumer::<jetstream::consumer::pull::Config>(&name).await {
                Ok(mut consumer) => consumer.info().await.unwrap().num_ack_pending >= n,
                Err(_) => false,
            }
        })
        .await;
    }

    async fn consumer(&self) -> jetstream::consumer::Info {
        let mut consumer: PullConsumer =
            self.stream.get_consumer(&ants_proto::inbox_consumer(&self.dev)).await.unwrap();
        consumer.info().await.unwrap().clone()
    }
}

fn warned(text: &str) -> String {
    prompt_text(text, true, 0)
}

async fn next_reply(replies: &mut async_nats::Subscriber) -> (ThreadId, String) {
    let msg = timeout(WAIT, replies.next()).await.expect("no reply").unwrap();
    let envelope: Envelope = serde_json::from_slice(&msg.payload).unwrap();
    let text = envelope.text.split_once(": ").expect("fake reply").1.to_owned();
    (envelope.thread_id, text)
}

async fn next_post(subscriber: &mut async_nats::Subscriber) -> ChannelPost {
    let msg = timeout(WAIT, subscriber.next()).await.expect("no post").unwrap();
    let post: ChannelPost = serde_json::from_slice(&msg.payload).unwrap();
    assert_eq!(post.check_subject(&msg.subject), Ok(()));
    post
}

async fn next_envelope(subscriber: &mut async_nats::Subscriber) -> Envelope {
    let msg = timeout(WAIT, subscriber.next()).await.expect("no message").unwrap();
    serde_json::from_slice(&msg.payload).unwrap()
}

/// How often the daemon tries again the messages the hub refused.
const STORE_EVERY: Duration = Duration::from_millis(50);

/// A real wait for a test of a message the hub keeps refusing: more retries of the store than [`MAX_ATTEMPTS`], which
/// nothing marks but the end of the refusals, to see none of them spend an attempt or store anything.
const STORE_RETRIES: Duration = STORE_EVERY.saturating_mul(MAX_ATTEMPTS as u32 + 5);

async fn until(what: &str, done: impl Fn() -> bool) {
    eventually_every(Duration::from_millis(10), WAIT, &format!("waiting for {what}"), async || done()).await;
}

/// Ask the daemon to cancel the prompt on `thread` until it answers, as the daemon may not listen yet.
async fn cancel(bus: &Bus, thread: &ThreadId) -> bool {
    let request = ants_proto::CancelRequest::new(bus.dev.clone(), thread.clone(), ants_test_support::human());
    ask_cancel(bus, &request, WAIT).await.expect("no answer to the cancel request").cancelled
}

/// Send `request` until the daemon answers or `wait` passes.
async fn ask_cancel(bus: &Bus, request: &ants_proto::CancelRequest, wait: Duration) -> Option<ants_proto::CancelReply> {
    let mut answers = bus.client.subscribe(request.reply_subject()).await.unwrap();
    let answer = timeout(wait, async {
        loop {
            let payload = serde_json::to_vec(request).unwrap();
            bus.client.publish(request.subject(), payload.into()).await.unwrap();
            if let Ok(Some(msg)) = timeout(Duration::from_millis(200), answers.next()).await {
                let answer: ants_proto::CancelReply = serde_json::from_slice(&msg.payload).unwrap();
                assert_eq!(answer.check_subject(&msg.subject), Ok(()));
                assert_eq!(answer.request_id, request.id);
                return answer;
            }
        }
    });
    answer.await.ok()
}

async fn queue_with(bus: &Bus, request: QueueRequest) -> ants_proto::QueueReply {
    query_queue(&bus.client, request).await
}

async fn query_queue(client: &async_nats::Client, request: QueueRequest) -> ants_proto::QueueReply {
    let mut answers = client.subscribe(request.reply_subject()).await.unwrap();
    timeout(WAIT, async {
        loop {
            let payload = serde_json::to_vec(&request).unwrap();
            client.publish(request.subject(), payload.into()).await.unwrap();
            if let Ok(Some(msg)) = timeout(Duration::from_millis(200), answers.next()).await {
                let answer: ants_proto::QueueReply = serde_json::from_slice(&msg.payload).unwrap();
                assert_eq!(answer.check_subject(&msg.subject), Ok(()));
                assert_eq!(answer.request_id, request.id);
                return answer;
            }
        }
    })
    .await
    .expect("no answer to the queue request")
}

async fn mark_of(bus: &Bus, message: &Envelope) -> Option<ants_proto::MessageMark> {
    let mark = bus.markers.get(ants_proto::message_mark_key(&bus.dev, &message.id)).await.unwrap();
    mark.map(|mark| serde_json::from_slice(&mark).unwrap())
}

fn ants<const N: usize>(names: [&str; N]) -> [UserId; N] {
    names.map(|name| name.parse().unwrap())
}

async fn inboxes<const N: usize>(bus: &Bus, ants: &[UserId; N]) -> [async_nats::Subscriber; N] {
    let mut subscribers = Vec::new();
    for ant in ants {
        subscribers.push(bus.client.subscribe(subject::inbox_of(ant)).await.unwrap());
    }
    bus.client.flush().await.unwrap();
    subscribers.try_into().unwrap_or_else(|_| unreachable!())
}

/// `stuck`'s escalation on `thread`, gone up `chains`, one per level.
fn escalated(stuck: &UserId, thread: &ThreadId, chains: &[&[UserId]]) -> ants_proto::Escalation {
    let mut escalation = ants_proto::Escalation::new(stuck.clone(), thread.clone(), EscalationReason::TurnBudget);
    for chain in chains {
        let ants_proto::Hop::Chain { escalation: up, .. } = escalation.up(chain, 5) else { panic!("a chain") };
        escalation = *up;
    }
    escalation
}

async fn read_notes(bus: &Bus, thread: &ThreadId) -> Vec<ants_proto::NotesPost> {
    crate::stream::notes::read(&bus.js, &"reader".parse().unwrap(), crate::stream::reading::Reading::Consumer, thread)
        .await
        .unwrap()
        .posts
}

/// The `no_reply` entry of the last timeline record of dev-a on `thread` holding one, and the message it is about,
/// once stored.
async fn no_reply_on(bus: &Bus, thread: &ThreadId) -> (Uuid, ants_proto::TimelineEntry) {
    let no_reply = |record: &ants_proto::Timeline| {
        record.entries.iter().any(|entry| matches!(entry, ants_proto::TimelineEntry::NoReply { .. }))
    };
    let records = timeline_on(bus, thread, |records| records.iter().any(no_reply)).await;
    let record = records.into_iter().rfind(no_reply).expect("a no_reply entry");
    let [entry] = &record.entries[..] else { panic!("{record:?}") };
    (record.message, entry.clone())
}

/// The timeline records stored on `thread`, oldest first, once there are as many as `whole` takes.
async fn timeline_on(
    bus: &Bus,
    thread: &ThreadId,
    whole: impl Fn(&[ants_proto::Timeline]) -> bool,
) -> Vec<ants_proto::Timeline> {
    let subject = subject::timeline(thread, &bus.dev);
    let mut records = Vec::new();
    eventually_every(Duration::from_millis(20), WAIT, "not the timeline records awaited", async || {
        records.clear();
        let mut next = None;
        while let Ok(msg) = bus.stream.direct_get_next_for_subject(subject.clone(), next).await {
            let record: ants_proto::Timeline = serde_json::from_slice(&msg.payload).unwrap();
            assert_eq!(record.check_subject(&msg.subject), Ok(()));
            records.push(record);
            next = Some(msg.sequence + 1);
        }
        whole(&records)
    })
    .await;
    records
}

/// How the prompts on `thread` ended, as the first `n` ends noted in its timeline tell, with their messages.
async fn ends_on(bus: &Bus, thread: &ThreadId, n: usize) -> Vec<(Uuid, ants_proto::TimelineEnd)> {
    let ends = |records: &[ants_proto::Timeline]| -> Vec<(Uuid, ants_proto::TimelineEnd)> {
        let ended = |record: &ants_proto::Timeline| -> Vec<_> {
            let ends = record.entries.iter().filter_map(|entry| match entry {
                ants_proto::TimelineEntry::Ended(end) => Some((record.message, end.clone())),
                _ => None,
            });
            ends.collect()
        };
        records.iter().flat_map(ended).collect()
    };
    let mut ended = ends(&timeline_on(bus, thread, |records| ends(records).len() >= n).await);
    ended.truncate(n);
    ended
}

/// Call the tool `name` of `mcp` with `args`, as the session of `thread` does.
async fn call_tool(mcp: &Mcp, thread: &ThreadId, name: &'static str, args: serde_json::Value) -> CallToolResult {
    call_tool_in(mcp, thread, std::path::Path::new("/"), name, args).await
}

/// [`call_tool`], of a session working in `dir`.
async fn call_tool_in(
    mcp: &Mcp,
    thread: &ThreadId,
    dir: &std::path::Path,
    name: &'static str,
    args: serde_json::Value,
) -> CallToolResult {
    use agent_client_protocol::v1::schema::McpServer;
    use rmcp::model::CallToolRequestParams;
    use rmcp::transport::StreamableHttpClientTransport;
    use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;

    let servers = mcp.servers()(&crate::harness::McpSession::test(thread, dir, true));
    let [McpServer::Http(server)] = &servers[..] else { panic!("one HTTP server") };
    let token = server.headers[0].value.strip_prefix("Bearer ").unwrap();
    let config = StreamableHttpClientTransportConfig::with_uri(server.url.as_str()).auth_header(token);
    let client = crate::test_support::mcp_client(StreamableHttpClientTransport::from_config(config)).await.unwrap();
    let serde_json::Value::Object(args) = args else { panic!("arguments are an object") };
    client.call_tool(CallToolRequestParams::new(name).with_arguments(args)).await.unwrap()
}
