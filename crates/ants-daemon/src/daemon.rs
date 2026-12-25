//! The inbox loop of one ant.
//!
//! Messages of one thread are handled one at a time, in order; different threads run concurrently, each in its own
//! harness from the pool.

use std::fmt::Display;
use std::sync::Arc;
use std::time::Duration;

use ants_proto::{BuiltinAnt, Envelope, Role, TIMELINE_EVERY, UserId, subject};
use anyhow::{Context as _, Result};
use async_nats::jetstream;
use futures::FutureExt as _;
use futures::stream::Stream;

use crate::admin::restart::Restarts;
use crate::approvals::NatsApprover;
use crate::channel::{Channels, Threads};
use crate::delivery::attempts::{Answered, Attempts};
use crate::delivery::dead::Buried;
use crate::delivery::unserved;
use crate::escalation::Escalator;
use crate::harness::PromptLimits;
use crate::limits::caps::Ledger;
use crate::limits::ratelimit::{self, Backoffs};
use crate::limits::signin;
use crate::mcp::{Colony, Mcp};
use crate::people::behalf::Records;
use crate::people::humans::Registry;
use crate::permission::Allowlist;
use crate::pool::{Pool, SessionStore};
use crate::profile::identity::Identity;
use crate::provider::Providers;
use crate::provider::events::{self, Lifecycle};
use crate::provider::wake;
use crate::publish::Publisher;
use crate::secrets::redact::Redactor;
use crate::stream::notes::NotesStore;
use crate::stream::reading::Reading;
use crate::sync::boxed;
use crate::trail::Trails;
use crate::worktrees::sweep::{self, Sweeper};
use crate::{bus, colony};

mod admission;
mod blocker_delivery;
mod burial;
mod control;
mod delivery;
mod handling;
mod holds;
mod incoming;
mod mcp_sign_in;
mod memories;
mod own_turn;
mod prompt;
mod queue;
mod redacting;
mod review;
mod settings;
mod setup;
mod steering;
mod window;

pub use admission::Claims;
pub(crate) use control::Cancels;
use incoming::{Handling, InHand, Incoming, Posted, Steered};
use prompt::Unnarrowed;
pub use settings::{
    Config, Connection, Dispatch, HarnessSettings, Policy, Pooling, Presence, Spending, Storage, WorktreeSettings,
};
use setup::{
    Bus, Services, connect, delivery_marks, end_runs_if_retired, enter_colony, forget_if_retired, growth, harness_pool,
    inbox_messages, publisher, services, settle_worktrees, storage_watcher, take_turn, trails, unsealed, wind_down,
    workload,
};

/// Period of the progress acks sent for every message in hand, from its arrival to its ack: waiting for its thread,
/// and prompting, which covers waiting for a harness, starting it and a tool request waiting for the human.
const PROGRESS_EVERY: Duration = Duration::from_secs(20);
/// Redelivery window: a message in hand of a daemon that crashed, or sent into a dead link, comes back this long after
/// its last progress ack.
const ACK_WAIT: Duration = ack_wait(PROGRESS_EVERY);
/// Attempts a message gets before it becomes a dead letter on `ants.dead.<ant>`.
const MAX_ATTEMPTS: i64 = 5;
/// The consumer allows one more delivery, to dead-letter a message whose last attempt never finished.
const MAX_DELIVER: i64 = MAX_ATTEMPTS + 1;
const RETRY_DELAY: Duration = Duration::from_secs(30);
/// How often messages held for the hub, its store full or out of reach, are tried again.
const STORE_EVERY: Duration = Duration::from_secs(10);
/// How often a daemon checks whether the ant went idle, for a clone's snapshot or to release it.
const IDLE_CHECK: Duration = Duration::from_millis(200);
/// How long a human's message from a machine's outbox waits for its thread's owner to be recorded.
const OWNER_LANDS_WITHIN: Duration = Duration::from_secs(10);
/// The header JetStream marks a message it sourced from another stream with.
const STREAM_SOURCE: &str = "Nats-Stream-Source";
/// How often idle harnesses are looked for.
const EVICT_EVERY: Duration = Duration::from_secs(30);
/// Inbox messages in hand per harness: prompting, or waiting for their thread or for a free harness. A thread's
/// messages past its first two widen that ([`window`]).
const IN_HAND_PER_HARNESS: usize = 2;
/// How long a daemon stopping waits for the ant's sense to note its growth ([`growth`]).
const GROWN_WAIT: Duration = Duration::from_secs(10);
/// The first wait before serving again an ant whose serving failed on a passing error ([`run_until`]), doubled on each
/// failure in a row up to [`RETRY_AT_MOST`].
const RETRY_FIRST: Duration = Duration::from_secs(1);
const RETRY_AT_MOST: Duration = Duration::from_secs(60);
/// How long a daemon stopping while its ant waits to be served again tries to remove the ant's colony entry.
const LEAVE_WITHIN: Duration = Duration::from_secs(2);

/// A few progress periods, so one late or lost progress ack does not redeliver a message still in hand.
const fn ack_wait(progress_every: Duration) -> Duration {
    progress_every.saturating_mul(3)
}

/// Serve the ant's inbox until Ctrl-C. Prompts in flight are finished first; a second Ctrl-C stops at once. Until
/// the NATS server can be reached and its JetStream answers the daemon keeps trying ([`bus::connect_retrying`]). A daemon
/// that serves a built-in ant and hands it over waits for its turn again.
pub async fn run(config: Config) -> Result<()> {
    let (stop, restarts, providers, sweeper) =
        (Stop::default(), Restarts::default(), Providers::default(), Sweeper::default());
    tokio::select! {
        served = boxed(|| run_until(config, &stop, &restarts, &providers, &sweeper)) => served,
        never = sweeper.run() => match never {},
    }
}

/// A request to stop serving one ant, as the first Ctrl-C does: it takes no more messages, hands back those waiting
/// and finishes the prompts in flight; a later Ctrl-C or SIGTERM stops it at once.
#[derive(Debug, Clone, Default)]
pub struct Stop {
    requested: Arc<tokio::sync::Notify>,
    reload: tokio::sync::watch::Sender<Option<Drain>>,
    #[cfg(test)]
    note_delay: Arc<std::sync::Mutex<Option<Duration>>>,
    #[cfg(test)]
    keeper_start_gate: Arc<std::sync::Mutex<Option<crate::tasks::keeper::tests::Gate>>>,
}

#[derive(Debug, Clone)]
struct Drain {
    since: chrono::DateTime<chrono::Utc>,
    replacement: Option<DrainReplacement>,
}

#[derive(Debug, Clone)]
struct DrainReplacement {
    deadline: tokio::time::Instant,
    retry_at: chrono::DateTime<chrono::Utc>,
    requested: ants_proto::RequestedWorker,
}

impl Stop {
    /// Ask the daemon to stop, also before it started serving.
    pub fn request(&self) {
        self.requested.notify_one();
    }

    #[cfg(test)]
    pub(super) fn delay_stop_note(&self, delay: Duration) {
        *self.note_delay.lock().unwrap() = Some(delay);
    }

    #[cfg(test)]
    fn gate_keeper_start(&self, gate: crate::tasks::keeper::tests::Gate) {
        *self.keeper_start_gate.lock().unwrap() = Some(gate);
    }

    fn gate_tasks(&self, _tasks: Option<&setup::Tasks>) {
        #[cfg(test)]
        if let Some(gate) = self.keeper_start_gate.lock().unwrap().clone()
            && let Some(tasks) = _tasks
        {
            tasks.keeping.gate_starts(gate);
        }
    }

    /// Drain for a replacement within its grace period, or to completion for a removal.
    /// Updating an existing replacement keeps its original deadline, and switching between replacement and removal
    /// keeps the start of the drain under way.
    pub fn reload(&self, next: Option<(Duration, ants_proto::RequestedWorker)>) {
        self.reload.send_if_modified(|current| {
            let now = chrono::Utc::now();
            let since = current.as_ref().map_or(now, |drain| drain.since);
            if let Some(drain) = current.as_mut() {
                match (&mut drain.replacement, &next) {
                    (Some(replacement), Some((_, requested))) => {
                        if replacement.requested == *requested {
                            return false;
                        }
                        replacement.requested = requested.clone();
                        return true;
                    }
                    (None, None) => return false,
                    _ => {}
                }
            } else {
                self.request();
            }
            *current = Some(Drain {
                since,
                replacement: next.map(|(grace, requested)| DrainReplacement {
                    deadline: tokio::time::Instant::now() + grace,
                    retry_at: now + chrono::Duration::from_std(grace).unwrap_or_default(),
                    requested,
                }),
            });
            true
        });
    }

    async fn reload_expired(&self, workload: &colony::Workload) {
        let mut changes = self.reload.subscribe();
        loop {
            let drain = changes.borrow_and_update().clone();
            let mut deadline = None;
            if let Some(Drain { since, replacement }) = drain {
                let (retry_at, requested, error) = if let Some(replacement) = replacement {
                    deadline = Some(replacement.deadline);
                    (replacement.retry_at, Some(replacement.requested), "config reload draining the inbox")
                } else {
                    (since, None, "removed from config, finishing prompts")
                };
                workload.drain(ants_proto::Unserved {
                    since,
                    retry_at,
                    error: error.to_owned(),
                    reload: Some(ants_proto::ReloadDrain { requested }),
                });
            }
            tokio::select! {
                biased;
                _ = changes.changed() => {}
                () = sleep_until(deadline) => return,
            }
        }
    }
}

/// [`run`], also stopping on `stop`'s request, restarting the ant's harnesses on the admin orders `restarts` passes on,
/// serving the ant with its provider among `providers`, those of the process, and registering its worktrees with
/// `sweeper`, whose loop ([`Sweeper::run`]) the caller runs beside it. Serving that fails, as when the
/// `ANTS` stream is at its consumer limit or the server stumbles, is tried again, after a wait doubling from
/// 1 s up to 60 s while it keeps failing; only an error of the ant's configuration
/// ([`Misconfigured`]) ends it. While it waits, the ant's colony entry says why and when it is tried again
/// ([`ants_proto::ColonyEntry::unserved`]), but for a built-in ant, whose entry would keep the other daemons serving it
/// from taking over. The first call of a process ends, in the background, what native harness CLIs of a daemon gone
/// left running (`harness::native::sweep_at_start`).
pub async fn run_until(
    config: Config,
    stop: &Stop,
    restarts: &Restarts,
    providers: &Providers,
    sweeper: &Sweeper,
) -> Result<()> {
    crate::harness::native::sweep_at_start();
    let _serving = crate::monitoring::metrics::ant(&config.ant).serving();
    let _served = restarts.serve(&config.ant);
    let harness = &config.harness.harness;
    if let Some(detail) = harness.unenforced(&config.policy.allow, !config.policy.escalation.escalate_to.is_empty()) {
        tracing::warn!(ant = %config.ant, fix = harness.gated_fix(), "{detail}");
    }
    let fallbacks = config.harness.fallbacks.iter().map(|fallback| &*fallback.harness);
    let spending = &config.spending;
    for (detail, harness) in crate::limits::caps::uncounted(
        &spending.caps,
        spending.pool.as_ref(),
        std::iter::once(&**harness).chain(fallbacks),
    ) {
        tracing::warn!(ant = %config.ant, fix = harness.uncounted_fix(), "{detail}");
    }
    let config = settle_worktrees(config).await;
    let (mut retry, mut failed_since) = (RETRY_FIRST, None);
    loop {
        if !stays(&config, stop, restarts).await {
            return Ok(());
        }
        let started = tokio::time::Instant::now();
        let mut connected = None;
        match boxed(|| serve(&config, stop, restarts, providers, sweeper, &mut connected)).await {
            Ok(Served::Stopped) => return Ok(()),
            Ok(Served::HandedOver) => tracing::info!("another daemon serves the ant; waiting for it to stop"),
            Ok(Served::Moved | Served::Leaving) => {}
            Err(e) if e.downcast_ref::<Misconfigured>().is_some() => return Err(e),
            Err(e) => {
                if started.elapsed() > RETRY_AT_MOST {
                    (retry, failed_since) = (RETRY_FIRST, None);
                }
                let error = format!("{e:#}");
                tracing::warn!(error, retry_in = ?retry, "the ant could not be served; trying again");
                let since = *failed_since.get_or_insert_with(chrono::Utc::now);
                crate::monitoring::metrics::ant(&config.ant).unserved();
                let js = connected.filter(|_| config.presence.builtin.is_none());
                if !wait_unserved(&config, js.as_ref(), Unserved { since, error, retry_in: retry }, stop).await {
                    return Ok(());
                }
                retry = retry.saturating_mul(2).min(RETRY_AT_MOST);
                continue;
            }
        }
        failed_since = None;
    }
}

/// Wait while the ant leaves this machine ([`crate::leaving::Marker`]): false when it left or `stop` comes first.
async fn stays(config: &Config, stop: &Stop, restarts: &Restarts) -> bool {
    let marker = crate::leaving::Marker::new(&config.storage.home);
    if !marker.exists() {
        return true;
    }
    let _resting = restarts.rest(&config.ant);
    tokio::select! {
        stays = marker.gone() => stays,
        () = stopped(stop) => false,
    }
}

/// Why and since when serving the ant failed, and how long until it is tried again.
struct Unserved {
    since: chrono::DateTime<chrono::Utc>,
    error: String,
    retry_in: Duration,
}

/// Wait `unserved.retry_in` before serving the ant again, its colony entry over `js` saying why
/// ([`colony::stand_unserved`]) when given: true, or false on a stop, the entry then removed.
async fn wait_unserved(config: &Config, js: Option<&jetstream::Context>, unserved: Unserved, stop: &Stop) -> bool {
    let Unserved { since, error, retry_in } = unserved;
    let mut entry = colony::entry(config).await;
    let retry_at = chrono::Duration::from_std(retry_in).map_or(entry.started_at, |wait| entry.started_at + wait);
    entry.unserved = Some(ants_proto::Unserved { since, error, retry_at, reload: None });
    let standing = async {
        match js {
            Some(js) => {
                let open = config.connection.creds.is_none();
                colony::stand_unserved(js, entry.clone(), ants_proto::COLONY_HEARTBEAT, open).await;
            }
            None => std::future::pending().await,
        }
    };
    tokio::select! {
        () = tokio::time::sleep(retry_in) => true,
        () = standing => true,
        () = stopped(stop) => {
            if let Some(js) = js {
                match tokio::time::timeout(LEAVE_WITHIN, colony::leave_unserved(js, &entry)).await {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => tracing::warn!(error = format!("{e:#}"), "leaving the colony; the entry expires on its own"),
                    Err(_) => tracing::warn!("leaving the colony took too long; the entry expires on its own"),
                }
            }
            false
        }
    }
}

/// An error of the ant's configuration, which serving it again would not mend: it stops serving the ant, until a
/// reload lists it again.
#[derive(Debug)]
pub struct Misconfigured(pub &'static str);

impl Display for Misconfigured {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

/// How [`serve`] ended.
#[derive(Debug, PartialEq, Eq)]
enum Served {
    Stopped,
    /// Another daemon took over the ant's colony entry.
    HandedOver,
    /// The ant's identity record was marked moved ([`ants_proto::AntIdentity::moved`]).
    Moved,
    /// The ant was released to leave this machine ([`crate::leaving`]).
    Leaving,
}

/// Serve the ant's inbox until Ctrl-C or `stop`, or until another daemon takes over its colony entry. A stop by a
/// retirement marked while served ([`events::mark_retired`]) deletes the ant's channel and done consumers
/// ([`bus::forget_retired`]) before it leaves the colony, which the retirement waits for to revoke its credentials.
/// The connection made is left in `connected`, for the colony entry of an ant whose serving failed.
async fn serve(
    config: &Config,
    stop: &Stop,
    restarts: &Restarts,
    providers: &Providers,
    sweeper: &Sweeper,
    connected: &mut Option<jetstream::Context>,
) -> Result<Served> {
    let allow = Allowlist::parse(&config.policy.allow).context(Misconfigured("the ant's `allow` rules"))?;
    // A mark left by an earlier retirement the ant was served again after, which a provider taking no events keeps.
    let retired_before = events::retirement(&config.storage.home).await;
    let Some((client, js)) = boxed(|| connect(&config.connection, &config.ant, stop)).await? else {
        tracing::info!("stopped before connecting");
        return Ok(Served::Stopped);
    };
    *connected = Some(js.clone());
    if !boxed(|| unsealed(config, &js, stop)).await {
        return Ok(Served::Stopped);
    }
    let (metrics, workload) = (crate::monitoring::metrics::ant(&config.ant), workload(config));
    let _connected = metrics.connected(client.clone(), workload.clone());
    let Some((entry, claimed)) = boxed(|| take_turn(config, &js, stop)).await? else {
        return Ok(Served::Stopped);
    };
    let account = || crate::people::humans::account(config.connection.creds.as_deref());
    let humans = Registry::new(config.policy.human.clone()).verifying_grants(account());
    let _watching = humans.watch(js.clone(), crate::people::humans::RETRY);
    let shared = Bus { config, client: &client, js: &js, humans: &humans, providers };
    let (services, launch) = boxed(|| services(shared, allow, &entry.machine, &metrics)).await?;
    let Services { redactor, reading, sessions_kv, lifecycle, .. } = &services;
    let stream = boxed(|| bus::open_stream(&js, &config.ant)).await?;
    let threads = Arc::new(Threads::new(js.clone(), config.ant.clone(), sessions_kv.clone()).reading(*reading));
    let turn_budget = services.escalator.turn_budget();
    let poster = delivery::thread_poster(js.clone(), threads.clone(), humans.clone(), turn_budget, redactor.clone());
    services.mcp.with_thread_posts(poster);
    let storage = storage_watcher(config, &js, sessions_kv);
    let sessions = SessionStore::kv(sessions_kv.clone(), config.ant.clone());
    let (outbox, attempts_kv) = (services.outbox.clone(), services.attempts_kv.clone());
    let waking = wake::serve(providers, &config.ant, &js, outbox, sessions.clone(), attempts_kv.clone()).await;
    let marks = delivery_marks(attempts_kv, &config.ant, &config.storage.home).await;
    let pool = boxed(|| harness_pool(config, launch, sessions, &services, &workload)).await;
    let publisher = publisher(config, &js, redactor, &pool).await;
    let (messages, channels, window) = boxed(|| inbox_messages(&js, &stream, config, &services)).await?;
    let provider = services.provider(providers.sense_of(&config.provider));
    // Read before entering the colony: whether another daemon served the ant, holding its attempts.
    let stops = crate::tasks::attempts::lost::StopNotes::read(services.attempts_kv.clone(), &entry).await;
    let before = boxed(|| crate::tasks::attempts::lost::Before::read(&js, &entry, stops)).await;
    let open = config.connection.creds.is_none();
    let enter =
        || enter_colony(&js, &config.connection.nats_url, entry.clone(), claimed, &workload, provider.sense, open);
    let registration = boxed(enter).await?;
    let wake_progress = waking.own().progress();
    let cancels = Cancels::default();
    let inbox = Inbox {
        client: &client,
        js: &js,
        ant: &config.ant,
        window: &window,
        settings: config.inbox(),
        reading: *reading,
        machine: &entry.machine,
        pool: &pool,
        running: Running { cancels: cancels.clone(), held: services.held.clone(), ..Running::default() },
        restarts,
        marks: &marks,
        wake_progress: Some(&wake_progress),
        mcp: Some(&services.mcp),
        approvals: Some(&services.approver),
        publisher: publisher.as_ref(),
        redactor,
        workload: &workload,
        metrics,
        ledger: &services.ledger,
        escalator: &services.escalator,
        notes: services.notes.as_ref(),
        threads: &threads,
        colony: &services.colony,
        humans: &humans,
        behalf: Records::new(js.clone(), config.connection.js_domain.clone(), account()),
        pacing: Pacing::default(),
        holds: services.inbox_holds(),
        provider,
        trails: boxed(|| trails(shared, &services, cancels)).await,
        teams: crate::teams::open(&js, config.connection.js_domain.as_ref()).await.ok(),
        tasks: services.tasks.as_ref().map(|tasks| tasks.stores.clone()),
        keeping: services.tasks.as_ref().map(|tasks| tasks.keeping.clone()),
        attempts: services.tasks.as_ref().map_or_else(Default::default, |tasks| tasks.events.clone()),
        takeover: services.tasks.as_ref().map_or_else(Default::default, |_| before.settled()),
    };
    let beside = Beside {
        config,
        stop,
        registration: &registration,
        storage: &storage,
        providers,
        sweeper,
        wakes: &waking.own(),
        tasks: services.tasks.as_ref(),
        before: &before,
    };
    let served = boxed(|| serve_inbox(&inbox, messages, channels, beside)).await?;
    end_runs_if_retired(&served, config, inbox.trails.as_ref(), retired_before).await;
    forget_if_retired(&served, config, &js, retired_before).await;
    boxed(|| wind_down(&served, registration, pool, lifecycle.as_ref(), growth(config, provider.identity, providers)))
        .await;
    Ok(served)
}

fn log_serving(config: &Config) {
    tracing::info!(
        ant = %config.ant,
        harness = %config.harness.harness,
        model_settings = ?config.harness.model_settings,
        workdir = %config.harness.workdir.display(),
        max_harnesses = config.pooling.max_harnesses,
        worktrees = config.worktrees.per_thread == Some(true),
        worktree_base = config.worktrees.base.as_str(),
        publish = config.worktrees.publish.as_str(),
        idle_timeout = ?config.pooling.idle_timeout,
        capabilities = ?config.presence.capabilities,
        allow = ?config.policy.allow,
        approval_timeout = ?config.policy.approval_timeout,
        limits = ?config.harness.limits,
        caps = ?config.spending.caps,
        human = %config.policy.human,
        escalation = ?config.policy.escalation,
        "serving inbox"
    );
}

/// What the dreams of the ant `config` serves take from its daemon.
fn dreaming(inbox: &Inbox<'_>, config: &Config) -> std::sync::Arc<dyn crate::sense::Dreaming> {
    std::sync::Arc::new(crate::sense::Daemon {
        js: inbox.js.clone(),
        js_domain: config.connection.js_domain.clone(),
        ant: config.ant.clone(),
        reading: inbox.reading,
        origins: inbox.mcp.and_then(crate::mcp::Mcp::origin_store).cloned(),
        workload: inbox.workload.clone(),
        started: chrono::Utc::now(),
        workdir: config.harness.workdir.clone(),
        sage: config.policy.sage.clone(),
        colony: crate::mcp::jetstream_colony(inbox.js.clone()),
        outbox: crate::mcp::jetstream_outbox(inbox.js.clone()),
        redactor: inbox.redactor.clone(),
        reactions: inbox.mcp.and_then(crate::mcp::Mcp::reaction_asker),
    })
}

fn watching(inbox: &Inbox<'_>) -> crate::sense::Watching {
    let trails =
        inbox.trails.clone().map(|trails| std::sync::Arc::new(trails) as std::sync::Arc<dyn crate::sense::TrailChecks>);
    crate::sense::Watching { trails, redactor: inbox.redactor.clone() }
}

/// The dispatcher of the ant's tasks, starting them by itself as they become due, with the board `tasks` its tools
/// use.
fn dispatcher<'a>(
    inbox: &Inbox<'a>,
    config: &'a Config,
    tasks: &setup::Tasks,
    wakes: &wake::OwnWakes,
    entries: tokio::sync::watch::Sender<Vec<ants_proto::TaskDue>>,
    starts: crate::tasks::attempts::lost::Starts,
) -> crate::tasks::dispatch::follow::Dispatcher<'a> {
    crate::tasks::dispatch::follow::Dispatcher {
        ant: &config.ant,
        js: inbox.js,
        reading: inbox.reading,
        stores: tasks.stores.clone(),
        keeping: tasks.keeping.clone(),
        machine: inbox.machine.parse().unwrap_or_else(|_| ants_proto::Machine::from_hostname(inbox.machine)),
        settings: config.dispatching(),
        pause: config.pause.clone(),
        wakes: wakes.clone(),
        trails: crate::colony::settings::TrailSwitches { colony: tasks.colony.clone(), ant: config.dispatch.trails },
        ledger: Some(inbox.ledger),
        retry: crate::tasks::dispatch::follow::RETRY,
        entries: Some(entries),
        channels: crate::chanadm::nats_admin(inbox.client.clone(), inbox.js.clone()),
        starts,
    }
}

/// The attempts of the ant's tasks, kept alive and ended by the events of its turns and sessions, with the board
/// `tasks` its tools use.
fn attempts<'a>(
    inbox: &Inbox<'a>,
    config: &'a Config,
    tasks: &setup::Tasks,
    wakes: &wake::OwnWakes,
    before: &'a crate::tasks::attempts::lost::Before,
) -> crate::tasks::attempts::Attempts<'a> {
    crate::tasks::attempts::Attempts {
        ant: &config.ant,
        stores: tasks.stores.clone(),
        keeping: tasks.keeping.clone(),
        machine: inbox.machine.parse().unwrap_or_else(|_| ants_proto::Machine::from_hostname(inbox.machine)),
        wakes: wakes.clone(),
        pool: inbox.pool,
        events: tasks.events.clone(),
        command_wait: config.harness.limits.timeout.unwrap_or(crate::tasks::attempts::COMMAND_WAIT),
        before,
    }
}

/// What ants share a read of the task queue by: the queue is an account's, so ants of other credentials, servers or
/// JetStream domains do not.
fn queue_read_key(config: &Config) -> String {
    let connection = &config.connection;
    format!("{}|{:?}|{:?}", connection.nats_url, connection.js_domain, connection.creds)
}

/// Register the ant's worktrees with `sweeper` while it serves, and what answers it with the ant's harness pool.
fn sweeping(
    inbox: &Inbox<'_>,
    config: &Config,
    sweeper: &Sweeper,
    tasks: Option<&setup::Tasks>,
) -> (Option<sweep::Registration>, sweep::Answers) {
    let (link, answers) = sweep::channel();
    let Some(worktrees) = inbox.pool.swept_worktrees() else { return (None, answers) };
    let board = tasks.map(|tasks| {
        (queue_read_key(config), std::sync::Arc::new(tasks.stores.clone()) as std::sync::Arc<dyn sweep::Board>)
    });
    let trails =
        inbox.trails.clone().map(|trails| std::sync::Arc::new(trails) as std::sync::Arc<dyn crate::sense::TrailChecks>);
    let checks = crate::worktrees::PrChecks {
        trails,
        workdir: config.harness.workdir.clone(),
        env: config.harness.env.clone(),
        allow: config.policy.allow.clone(),
        unasked: config.harness.harness.bypasses_permissions(),
    };
    let ant = sweep::Ant {
        ant: config.ant.clone(),
        worktrees,
        threads: std::sync::Arc::new(link),
        board,
        checks: Some(checks),
        cap: config.worktrees.cap,
        sweep: config.worktrees.sweep,
    };
    (Some(sweeper.register(ant)), answers)
}

/// The leads' loop of the ant: the clocks, stalls, digest and notices of the boards it leads ([`crate::tasks::leads`]).
fn leads<'a>(
    inbox: &Inbox<'a>,
    config: &'a Config,
    tasks: &setup::Tasks,
    wakes: &wake::OwnWakes,
) -> crate::tasks::leads::follow::Leads<'a> {
    crate::tasks::leads::follow::Leads {
        me: &config.ant,
        js: inbox.js,
        domain: config.connection.js_domain.as_ref(),
        stores: tasks.stores.clone(),
        keeping: tasks.keeping.clone(),
        wakes: wakes.clone(),
        clocks: config.dispatch.clocks,
        escalate_after: config.policy.escalation.after,
        tick: crate::tasks::leads::TICK,
    }
}

/// The checker of the waits the ant declares on its tasks, fed the entries the dispatcher reads as `entries`.
fn waits<'a>(
    inbox: &Inbox<'a>,
    config: &'a Config,
    attempts: &'a crate::tasks::attempts::Attempts<'a>,
    entries: tokio::sync::watch::Receiver<Vec<ants_proto::TaskDue>>,
) -> crate::tasks::waits::checker::Checker<'a> {
    crate::tasks::waits::checker::Checker {
        attempts,
        js: inbox.js,
        entries,
        workdir: &config.harness.workdir,
        env: &config.harness.env,
        remote: crate::tasks::waits::checker::Remote {
            trails: inbox
                .trails
                .clone()
                .map(|trails| std::sync::Arc::new(trails) as std::sync::Arc<dyn crate::sense::TrailChecks>),
            allow: &config.policy.allow,
            unasked: config.harness.harness.bypasses_permissions(),
            redactor: inbox.redactor.clone(),
            tell_after: None,
        },
    }
}

/// What the ant's inbox is served beside, as [`serve`] has it.
#[derive(Clone, Copy)]
struct Beside<'a> {
    config: &'a Config,
    stop: &'a Stop,
    /// The ant's place in the colony, which another daemon may take over.
    registration: &'a colony::Registration,
    /// The watch of the room the ant's records have left.
    storage: &'a crate::monitoring::storage::Watcher,
    /// The providers of the process, among which the ant's.
    providers: &'a Providers,
    /// The sweeper of the worktrees of the process's ants, which the ant registers its with.
    sweeper: &'a Sweeper,
    /// The wakes ants sends the ant itself, starting its tasks ([`crate::tasks::dispatch`]).
    wakes: &'a wake::OwnWakes,
    /// The task board, None on a bus without it, where nothing is dispatched.
    tasks: Option<&'a setup::Tasks>,
    /// Who served the ant before, as the colony said when this daemon started, for the attempts it held.
    before: &'a crate::tasks::attempts::lost::Before,
}

async fn watch_unserved(inbox: &Inbox<'_>, config: &Config) -> Result<unserved::Watch> {
    Ok(unserved::Watch::new(
        inbox.js,
        config.connection.js_domain.as_ref(),
        config.ant.clone(),
        Role::Ant,
        inbox.colony.clone(),
    )
    .await?
    .reading(inbox.reading))
}

/// Serve the inbox, and the ant's watches beside it, until a stop, the hand-over or the move: which one ended it. A
/// hand-over or a move drains the ant as a first stop does.
async fn serve_inbox<S, E>(inbox: &Inbox<'_>, messages: S, channels: Channels, beside: Beside<'_>) -> Result<Served>
where
    S: Stream<Item = Result<jetstream::Message, E>> + Unpin,
    E: Display,
{
    let Beside { config, stop, registration, storage, providers, sweeper, wakes, tasks, before } = beside;
    log_serving(config);
    let mut unserved = watch_unserved(inbox, config).await?;
    let _sense_workdirs =
        inbox.provider.sense.zip(inbox.mcp).map(|(sense, mcp)| sense.workdirs(&config.ant, mcp.workdirs()));
    let scheduler = inbox.provider.sense.map(|sense| {
        sense.schedule(config, inbox.machine, dreaming(inbox, config), inbox.workload.clone(), watching(inbox))
    });
    let (ended, released, mut asked) = (std::cell::Cell::new(None), tokio::sync::Notify::new(), 0);
    let memories = memories::Shown {
        client: inbox.client,
        ant: &config.ant,
        core: &config.harness.core,
        remote: config.policy.remote_admin,
        humans: inbox.humans,
        provider: async || {
            let identity = match inbox.provider.identity {
                Some(identity) => identity.id().await.ok().flatten(),
                None => None,
            };
            (providers.of(&config.ant).await, identity)
        },
    };
    let (entries, entries_read) = tokio::sync::watch::channel(Vec::new());
    stop.gate_tasks(tasks);
    let dispatcher = tasks.map(|tasks| dispatcher(inbox, config, tasks, wakes, entries, before.starts.clone()));
    let attempts = tasks.map(|tasks| attempts(inbox, config, tasks, wakes, before));
    let attempt_events = tasks.and_then(|tasks| crate::sync::MutexExt::locked(&tasks.receiver).take());
    let waits = attempts.as_ref().map(|attempts| waits(inbox, config, attempts, entries_read));
    let leads = tasks.map(|tasks| leads(inbox, config, tasks, wakes));
    let (_swept, answers) = sweeping(inbox, config, sweeper, tasks);
    // The first stop is Ctrl-C, a stop request, the hand-over or the move, after which the prompts in flight finish
    // while the stop is told; the second only Ctrl-C or a stop request.
    let stop_or_hand_over = || {
        asked += 1;
        let (first, ended, released) = (asked == 1, &ended, &released);
        async move {
            let moved = async {
                match inbox.provider.identity {
                    Some(identity) => identity.moved(crate::profile::identity::MOVED_EVERY).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                () = stopped(stop) => ended.set(Some(Served::Stopped)),
                () = registration.lost(), if first => {
                    tracing::info!("another daemon took over the ant; taking no more messages");
                }
                mark = moved, if first => {
                    tracing::info!("the ant was moved to {}; taking no more messages", mark.to());
                    ended.set(Some(Served::Moved));
                }
                () = released.notified(), if first => {
                    tracing::info!("the ant leaves this machine; taking no more messages");
                    ended.set(Some(Served::Leaving));
                }
            }
        }
    };
    let leave = leave_stop_note(inbox, registration, before, attempts.as_ref(), scheduler.as_ref(), stop)
        .boxed_local()
        .shared();
    // Reload expiry drops inbox prompts, not a dispatcher's in-flight start that the stop note must wait for.
    let mut dispatching = dispatcher.as_ref().map(|d| Box::pin(d.run_monitored(|| inbox.task_hold(), inbox.workload)));
    tokio::select! {
        () = stop.reload_expired(inbox.workload) => {
            expire_reload(inbox, stop, leave.clone(), dispatching, &ended).await;
        }
        () = boxed(|| inbox.serve(messages, channels, config.pooling.idle_timeout, stop_or_hand_over, leave.clone())) => {}
        () = or_pending(inbox.wake_progress.map(|progress| boxed(|| progress.persist_starts()))) => {}
        () = boxed(|| inbox.escalator.deadlines()) => {}
        () = answers.serve(inbox.pool) => {}
        () = boxed(|| inbox.hear_cancels()) => {}
        () = inbox.hear_restarts() => {}
        () = boxed(|| inbox.hear_clones()) => {}
        () = boxed(|| inbox.hear_leaving(&released)) => {}
        () = inbox.hear_mcp() => {}
        () = boxed(|| inbox.conduct_trails()) => {}
        () = memories.hear() => {}
        () = or_pending(inbox.provider.sense.map(|sense| sense.publish(&config.ant, inbox.workload))) => {}
        () = crate::secrets::creds::recheck(config.connection.creds.as_deref()) => {}
        () = boxed(|| storage.watch(crate::monitoring::storage::CHECK_EVERY)) => {}
        () = tell_unserved(inbox.js, inbox.humans, &mut unserved) => {}
        () = events::done::hear(inbox.js, inbox.ant, inbox.provider.identity, inbox.provider.lifecycle, async |thread| {
            inbox.pool.has_session(thread).await
        }) => {}
        () = or_pending(dispatching.as_mut()) => {}
        () = or_pending(attempts.as_ref().zip(attempt_events).map(|(a, events)| Box::pin(a.run(events)))) => {}
        () = or_pending(waits.as_ref().map(|w| Box::pin(w.run()))) => {}
        () = or_pending(leads.as_ref().map(|l| Box::pin(l.run()))) => {}
    }
    if let Some(mcp) = inbox.mcp {
        mcp.shutdown();
    }
    if let Some(scheduler) = &scheduler {
        scheduler.stop().await;
    }
    let unasked = if registration.is_lost() { Served::HandedOver } else { Served::Stopped };
    Ok(ended.take().unwrap_or(unasked))
}

async fn expire_reload(
    inbox: &Inbox<'_>,
    stop: &Stop,
    leave: impl Future<Output = ()>,
    dispatching: Option<impl Future<Output = ()>>,
    ended: &std::cell::Cell<Option<Served>>,
) {
    ended.set(Some(Served::Stopped));
    inbox.workload.stop_taking();
    inbox.metrics.reload_expired();
    tracing::warn!(ant = %inbox.ant, "reload grace expired, stopping mid-prompt for redelivery");
    let leave = async {
        tokio::select! {
            () = leave => {}
            () = or_pending(dispatching) => {}
        }
    };
    tokio::pin!(leave);
    tokio::select! {
        () = &mut leave => {}
        () = stopped(stop) => {
            if tokio::time::timeout(queue::LEAVE_FORCED, &mut leave).await.is_err() {
                tracing::warn!("stopping before the stop note is left; the attempts it cuts end lost");
            }
        }
    }
}

/// Hold the dispatcher from starting attempts and stop the scheduler, so no dream or check starts while the note is
/// written, then leave the note of the daemon's orderly stop, on its first stop unless another daemon took the ant
/// over (`registration` lost): once the inbox takes no more messages, beside the prompts in flight
/// finishing and a second stop still heard, so a kill past the service manager's stop timeout still leaves it, and the
/// attempts the stop cuts end interrupted, not lost ([`crate::tasks::attempts::lost`]), none starting after it.
async fn leave_stop_note(
    inbox: &Inbox<'_>,
    registration: &colony::Registration,
    before: &crate::tasks::attempts::lost::Before,
    attempts: Option<&crate::tasks::attempts::Attempts<'_>>,
    scheduler: Option<&crate::sense::Serving>,
    _stop: &Stop,
) {
    #[cfg(test)]
    if let Some(gate) = _stop.keeper_start_gate.lock().unwrap().as_ref() {
        gate.note_intake.send_replace(Some(inbox.workload.taking_stopped()));
    }
    inbox.holds.stopping.store(true, std::sync::atomic::Ordering::Relaxed);
    if let Some(scheduler) = scheduler {
        scheduler.stop().await;
    }
    #[cfg(test)]
    {
        let delay = _stop.note_delay.lock().unwrap().take();
        if let Some(delay) = delay {
            tokio::time::sleep(delay).await;
        }
    }
    if let Some(attempts) = attempts.filter(|_| !registration.is_lost()) {
        before.stopping(attempts.stop_cuts().await).await;
    }
}

/// `work` when there is some, else nothing, ever: what a service the ant may lack does beside its inbox.
async fn or_pending(work: Option<impl Future<Output = ()>>) {
    match work {
        Some(work) => work.await,
        None => std::future::pending().await,
    }
}

/// Ctrl-C, SIGTERM or a request on `stop`, whichever comes first.
async fn stopped(stop: &Stop) {
    let signal = async {
        if let Err(e) = stop_signal().await {
            tracing::warn!(error = %e, "waiting for Ctrl-C or SIGTERM");
            std::future::pending::<()>().await;
        }
    };
    tokio::select! {
        () = signal => {}
        () = stop.requested.notified() => {}
    }
}

/// Ctrl-C, or SIGTERM, which launchd and systemd send to stop a service; on Windows Ctrl-C, Ctrl-Break, or the console
/// closing or the system shutting down.
pub async fn stop_signal() -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut terminate = signal(SignalKind::terminate())?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result,
            _ = terminate.recv() => Ok(()),
        }
    }
    #[cfg(windows)]
    {
        use tokio::signal::windows::{ctrl_break, ctrl_close, ctrl_shutdown};
        let (mut brk, mut close, mut shutdown) = (ctrl_break()?, ctrl_close()?, ctrl_shutdown()?);
        tokio::select! {
            result = tokio::signal::ctrl_c() => result,
            _ = brk.recv() => Ok(()),
            _ = close.recv() => Ok(()),
            _ = shutdown.recv() => Ok(()),
        }
    }
}

/// How often the inbox acks, retries, stores and checks; tests shorten them.
struct Pacing {
    /// How long a message that failed waits before it is tried again.
    retry_delay: Duration,
    /// Period of the progress acks of the messages in hand.
    progress_every: Duration,
    /// How often at most a prompt's tool-call timeline is stored while it runs.
    timeline_every: Duration,
    /// How often a signed-out harness, or one failing to start, is checked.
    sign_in_every: Duration,
    /// How long messages wait out a provider limit.
    backoffs: Backoffs,
    /// How long a fallback that turned a message away is passed over, unless its provider limit says.
    fallback_retry: Duration,
    /// How often messages held for the hub are tried again.
    store_every: Duration,
    /// The longest a message waits for its thread's git worktree to be tried again.
    worktree_wait_max: Duration,
}

impl Default for Pacing {
    fn default() -> Self {
        Self {
            retry_delay: RETRY_DELAY,
            progress_every: PROGRESS_EVERY,
            timeline_every: TIMELINE_EVERY,
            sign_in_every: signin::CHECK_EVERY,
            backoffs: ratelimit::BACKOFFS,
            fallback_retry: crate::limits::fallback::RETRY_AFTER,
            store_every: STORE_EVERY,
            worktree_wait_max: holds::WORKTREE_WAIT_MAX,
        }
    }
}

/// The prompts running, and what the inbox keeps of them.
#[derive(Default)]
struct Running {
    /// The prompts running, for `ants cancel`.
    cancels: Cancels,
    /// The prompts running that take messages joining them.
    steers: steering::Steers,
    /// The senders whose narrowing the harness, running its tools unasked, was warned not to apply.
    unnarrowed: Unnarrowed,
    /// The prompts the daemon itself holds, which are not silent meanwhile.
    held: crate::limits::held::Held,
}

/// What is kept of the deliveries of the ant's messages: the attempts on the bus, and on the machine the answers and
/// the dead letters still to be stored.
struct Marks {
    attempts: Attempts,
    answered: Answered,
    /// Messages whose dead letter waits in the machine's outbox, to bury again on their redelivery.
    buried: Buried,
}

impl Marks {
    /// The marks of `ant`, its attempts in `attempts` and the rest in its `home`.
    fn new(attempts: crate::records::direct_kv::DirectKv, ant: &UserId, home: &std::path::Path) -> Self {
        Self {
            attempts: Attempts::new(attempts, ant.clone()),
            answered: Answered::new(home),
            buried: Buried::new(home),
        }
    }
}

/// What the inbox takes of the ant's settings ([`Config::inbox`]).
#[derive(Clone, Copy)]
struct InboxSettings<'a> {
    builtin: Option<BuiltinAnt>,
    /// Whether the ant is paused: then no prompt starts, the messages in hand waiting.
    pause: &'a crate::pause::Pause,
    /// The ant's drift, which its colony entry reports as it changes.
    drift: &'a crate::profile::shared::Drift,
    limits: PromptLimits,
    /// The ant's home, where a clone's copy of its threads' history is ([`crate::stream::history::cloned`]).
    home: &'a std::path::Path,
}

/// The ant's identity record and what its provider takes of its inbox.
#[derive(Clone, Copy)]
struct Provider<'a> {
    /// The ant's identity record, which counts each prompt completed; None when it cannot be read.
    identity: Option<&'a Identity>,
    /// Told of the threads the ant starts ([`Inbox::thread_started`]) and of the plans its prompts end with; None when
    /// its provider takes no events.
    lifecycle: Option<&'a Lifecycle>,
    /// The ant's sense, which takes its sage's answers to the reviews of its dreams ([`Inbox::arrived`]) and is told
    /// of its growth ([`Inbox::count_prompt`]); None when sense is not its provider.
    sense: Option<&'a crate::sense::Sense>,
}

struct Inbox<'a> {
    client: &'a async_nats::Client,
    js: &'a jetstream::Context,
    ant: &'a UserId,
    /// How many messages the inbox and channel consumers hand over before their acks.
    window: &'a window::Window,
    /// What the inbox takes of the ant's settings.
    settings: InboxSettings<'a>,
    /// How the daemon reads through the ant's own readers ([`Reading::daemon`]).
    reading: Reading,
    /// The machine its notices name, as its colony entry does.
    machine: &'a str,
    pool: &'a Pool,
    /// The prompts running, and what the inbox keeps of them.
    running: Running,
    /// Where admin orders to restart the ant's harnesses arrive.
    restarts: &'a Restarts,
    /// What is kept of the deliveries of the ant's messages.
    marks: &'a Marks,
    wake_progress: Option<&'a crate::tasks::wake_progress::Progress>,
    mcp: Option<&'a Mcp>,
    /// Takes the decisions ants of the ant's chain send on its tool requests.
    approvals: Option<&'a NatsApprover>,
    /// Pushes the branch of a thread holding new commits, with a draft pull request.
    publisher: Option<&'a Publisher>,
    /// Hides secrets in what the harness streams and answers.
    redactor: &'a Redactor,
    /// Counts the messages being handled and the live harnesses, for the colony.
    workload: &'a std::sync::Arc<colony::Workload>,
    /// The ant's counters, for monitoring.
    metrics: std::sync::Arc<crate::monitoring::metrics::Ant>,
    ledger: &'a Ledger,
    /// Sends what the ant cannot settle up its chain, and notes the answers.
    escalator: &'a Escalator,
    /// The thread notes, where the members of an escalation group other than its leader answer.
    notes: &'a dyn NotesStore,
    threads: &'a Threads,
    /// The colony, for the members a triage prompt shows.
    colony: &'a Colony,
    /// Who is a human, and who gets the escalations of a thread with no owner.
    humans: &'a Registry,
    /// The assistants' records, against which an `on_behalf_of` is checked with the grants of `humans`.
    behalf: Records,
    /// How often the inbox acks, retries, stores and checks.
    pacing: Pacing,
    /// What holds the messages while the ant's own harness cannot answer, and the sign-ins to tell.
    holds: holds::Holds,
    /// The ant's identity record and what its provider takes of its inbox.
    provider: Provider<'a>,
    /// The trails the ant conducts, which take the replies to their steps ([`Inbox::arrived`]); None when the bus
    /// keeps no runs.
    trails: Option<Trails>,
    /// The team directory, whose note of the ant's team opens the first prompt of each session.
    teams: Option<crate::records::direct_kv::DirectKv>,
    /// The stores of the tasks, whose queue the work note of the first prompt of each session is made of.
    tasks: Option<crate::tasks::Stores>,
    /// Where internal task wakes ask for durable keeper operations.
    keeping: Option<crate::tasks::keeper::Keeping>,
    /// Where the ends of the ant's turns and sessions are told, for the attempts at tasks they hold.
    attempts: crate::tasks::attempts::Events,
    /// Whether the attempts held as the daemon started are settled, before which ants' own wakes of attempts wait.
    takeover: crate::tasks::attempts::lost::Settled,
}

impl Inbox<'_> {
    fn progress(&self) -> tokio::time::Interval {
        tokio::time::interval_at(tokio::time::Instant::now() + self.pacing.progress_every, self.pacing.progress_every)
    }

    /// Conduct the ant's trails, the orders about their runs reaching them meanwhile; nothing, ever, when the bus
    /// keeps no runs.
    async fn conduct_trails(&self) {
        let Some(trails) = &self.trails else { return std::future::pending().await };
        let _conducted = self.restarts.conduct(self.ant, trails);
        let _measured = self.metrics.conducting(trails.clone());
        trails.serve().await;
    }

    /// Wait for `work`, telling the server meanwhile that `msg` is still being worked on.
    async fn acking<T>(&self, msg: &jetstream::Message, work: impl Future<Output = T>) -> T {
        bus::in_progress(msg, self.pacing.progress_every, work).await
    }
}

/// Tell a human of the messages the ant sent that keep waiting for an ant no daemon serves ([`unserved`]): the owner
/// they name, else the default human, on a thread of its own.
async fn tell_unserved(js: &jetstream::Context, humans: &Registry, watch: &mut unserved::Watch) {
    let ant = watch.sender().clone();
    loop {
        for found in watch.next(|user| humans.is_human(user)).await {
            let Some(found) = watch.claim(found).await else { continue };
            let to = humans.owner_or_default(found.owner.as_ref());
            let notice = Envelope::new(ant.clone(), to, found.text(&ant, chrono::Utc::now()))
                .as_notice(ants_proto::NoticeKind::Unserved);
            if let Err(e) = bus::publish_json(js, notice.subject(), &notice, None).await {
                tracing::warn!(waiting_for = %found.ant, error = format!("{e:#}"), "telling a human of messages waiting");
            }
        }
    }
}

/// Whether `msg` came through the channel consumer.
fn is_post(msg: &jetstream::Message) -> bool {
    let prefix = subject::ALL_CHANNELS.trim_end_matches('>');
    msg.subject.starts_with(prefix)
}

fn stream_seq(msg: &jetstream::Message) -> Option<u64> {
    msg.info().ok().map(|info| info.stream_sequence)
}

async fn sleep_until(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests;
