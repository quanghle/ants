//! `ants status`: what waits on the human by kind, the ants working and their spend that UTC day, in one line for a
//! status bar (`--tmux`) or a script (`--json`). Reads once, for at most [`WITHIN`], as a status bar runs it every few
//! seconds: no title, TL;DR or thread's spend, which no count needs, and the done states and the day's spend by one
//! consumer each ([`followed`]). What it could not read in time shows as `?` (null in JSON).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use ants_client::entry::Entry;
use ants_daemon::limits::caps::Spent;
use ants_daemon::records::direct_kv::DirectKv;
use ants_proto::{Activity, Reminders, SESSIONS_BUCKET, STREAM, ThreadDone, ThreadId, UserId};
use anyhow::{Result, bail};
use async_nats::jetstream;
use chrono::{DateTime, Utc};
use serde::Serialize;

use super::SINCE;
use super::cards::followed;
use super::home::{self, Why};
use super::model::Model;
use crate::live::{self, State};
use crate::people::behalf::Checker;
use crate::threads::thread::Parser;
use crate::threads::thread_meta::{self, Meta};
use crate::tools::Update;

/// How long `ants status` reads.
const WITHIN: Duration = Duration::from_secs(3);
/// How long it waits for the entries put since a while ago before reading them one by one: an uplink of a leaf node
/// that denies the consumer never answers.
const CONSUMED_WITHIN: Duration = Duration::from_secs(1);
/// How much earlier than needed the entries are read from, for a clock that is off.
const MARGIN: Duration = Duration::from_hours(1);

/// What `ants status` tells; None for what was not read in time.
#[derive(Debug, Default, PartialEq, Serialize)]
pub struct Status {
    /// How many home items there are of each kind.
    pub home: Counts,
    /// The ants working, as the colony says.
    pub working: Option<Vec<UserId>>,
    /// What the ants spent that UTC day, in dollars.
    pub spend_today: Option<f64>,
}

#[derive(Debug, Default, PartialEq, Serialize)]
pub struct Counts {
    pub approve: Option<usize>,
    pub question: Option<usize>,
    pub stuck: Option<usize>,
    pub task: Option<usize>,
    pub message: Option<usize>,
    pub mention: Option<usize>,
    pub finished: Option<usize>,
}

/// What was read in time, each part None when not.
#[derive(Default)]
struct Parts {
    threads: Option<(State, Vec<Entry>)>,
    marker: Option<ants_proto::ReadMarker>,
    humans: Option<ants_proto::Humans>,
    approvals: Option<Vec<ants_proto::ApprovalRequest>>,
    colony: Option<Vec<ants_proto::ColonyEntry>>,
    /// The done states put since the window read started: all of them, or None when they are to be read one by one.
    done: Option<HashMap<ThreadId, ThreadDone>>,
    reminders: Option<Reminders>,
    today: Option<Vec<(UserId, Spent)>>,
}

/// What was read, as the home of `ants chat` takes it.
struct Seen {
    model: Model,
    now: DateTime<Utc>,
    /// Whether the threads, the read marker, the tool requests and the done states were read.
    threads: bool,
    marker: bool,
    approvals: bool,
    done: bool,
    /// Whether every done state put since the window started is had.
    since: bool,
    working: Option<Vec<UserId>>,
    today: bool,
}

impl Seen {
    /// What `parts` tell `me`, at `now`.
    fn new(parts: Parts, me: &UserId, now: DateTime<Utc>) -> Self {
        let (state, entries, threads) = match parts.threads {
            Some((state, entries)) => (state, entries, true),
            None => (State::new(me.clone(), SINCE), Vec::new(), false),
        };
        let mut model = Model::new(state, String::new());
        let (marker, approvals) = (parts.marker.is_some(), parts.approvals.is_some());
        let (since, today) = (parts.done.is_some(), parts.today.is_some());
        model.data.humans = parts.humans;
        model.data.marker = parts.marker;
        model.stored(entries, now);
        for request in parts.approvals.unwrap_or_default() {
            model.data.live.approval(&Update::Pending(request));
        }
        let cards = &mut model.data.cards;
        (cards.done, cards.today) = (parts.done.unwrap_or_default(), parts.today);
        cards.reminders = parts.reminders.unwrap_or_default();
        cards.snoozed = std::mem::take(&mut cards.reminders.snoozed);
        let working = parts.colony.map(|colony| {
            colony.into_iter().filter(|e| e.activity == Activity::Working).map(|e| e.ant).collect::<Vec<_>>()
        });
        Self { model, now, threads, marker, approvals, done: true, since, working, today }
    }

    /// The threads whose done state decides what is counted and is yet to be read: those with a reason for an item that
    /// a done thread lists no more. A thread with a message in the window was marked done since that one, if its mark
    /// holds, so the states put since the window started tell.
    fn undecided(&self) -> HashSet<ThreadId> {
        let data = &self.model.data;
        let open = |thread: &ThreadId| data.live.summary(thread).is_none_or(|s| s.last_reopening == 0);
        ants_client::home::reasons(data, self.now)
            .into_iter()
            .filter(|reason| !matches!(reason.why, Why::Approval | Why::Reminder))
            .map(|reason| reason.thread)
            .filter(|thread| !self.since || open(thread))
            .collect()
    }

    /// Read the done states [`Seen::undecided`] needs, by `deadline`.
    async fn decide(&mut self, meta: Option<&Meta>, deadline: tokio::time::Instant) {
        let threads = self.undecided();
        if threads.is_empty() {
            return;
        }
        let read = async { meta.ok_or_else(|| anyhow::anyhow!("no done states"))?.dones(&threads).await };
        match within(deadline, read).await {
            Some(done) => self.model.data.cards.done.extend(done),
            None => self.done = false,
        }
    }

    fn status(&self) -> Status {
        let items = home::items(&self.model.data, self.now);
        let count = |why: Why, known: bool| known.then(|| items.iter().filter(|i| i.why == why).count());
        let Self { threads, marker, approvals, done, .. } = *self;
        Status {
            home: Counts {
                approve: count(Why::Approval, approvals),
                question: count(Why::Question, threads),
                stuck: count(Why::Stuck, threads),
                task: count(Why::Task, threads && marker),
                message: count(Why::Message, threads && marker),
                mention: count(Why::Mention, threads && marker),
                finished: count(Why::Finished, threads && done && marker),
            },
            working: self.working.clone(),
            spend_today: self.today.then(|| self.model.data.cards.today().map_or(0.0, |s: Spent| s.cost)),
        }
    }
}

impl Status {
    /// How many home items there are, if all were read.
    fn waiting(&self) -> Option<usize> {
        let Counts { approve, question, stuck, task, message, mention, finished } = self.home;
        Some(approve? + question? + stuck? + task? + message? + mention? + finished?)
    }

    /// One short line, for tmux's status-right: `⚑3 ◐2 $4.12`.
    pub fn tmux(&self) -> String {
        let spend = self.spend_today.map_or_else(|| "$?".to_owned(), super::work::dollars);
        format!("⚑{} ◐{} {spend}", or_unknown(self.waiting()), or_unknown(self.working.as_ref().map(Vec::len)))
    }

    /// One line: `1 approve · 0 question · 0 stuck · 0 task · 1 message · 2 mention · 1 finished │ ◐ dev-a · ◐ scout │ $4.12 today`.
    pub fn line(&self) -> String {
        let Counts { approve, question, stuck, task, message, mention, finished } = self.home;
        let counts = [
            (approve, Why::Approval),
            (question, Why::Question),
            (stuck, Why::Stuck),
            (task, Why::Task),
            (message, Why::Message),
            (mention, Why::Mention),
            (finished, Why::Finished),
        ]
        .map(|(n, why)| format!("{} {}", or_unknown(n), why.label()))
        .join(" · ");
        let working = match &self.working {
            None => "? working".to_owned(),
            Some(ants) if ants.is_empty() => "no ant working".to_owned(),
            Some(ants) => ants.iter().map(|a| format!("◐ {a}")).collect::<Vec<_>>().join(" · "),
        };
        let spend = self.spend_today.map_or_else(|| "$?".to_owned(), super::work::dollars);
        format!("{counts} │ {working} │ {spend} today")
    }
}

fn or_unknown(n: Option<usize>) -> String {
    n.map_or_else(|| "?".to_owned(), |n| n.to_string())
}

/// `ants status`: read for at most [`WITHIN`], then print what was read in time.
pub async fn run(nats: &crate::connection::Nats<'_>, tmux: bool, json: bool) -> Result<()> {
    let me = &nats.me.id;
    if !nats.me.role.is_human() {
        bail!("the credentials of {me} are an ant's; `ants status` tells what waits on a human");
    }
    let deadline = tokio::time::Instant::now() + WITHIN;
    let seen = match tokio::time::timeout_at(deadline, nats.connect_only("ants-status")).await {
        Ok(Ok((_, js))) => Box::pin(read(nats, &js, deadline)).await,
        Ok(Err(e)) => {
            eprintln!("reaching the server: {e:#}");
            Seen::new(Parts::default(), me, Utc::now())
        }
        Err(_) => Seen::new(Parts::default(), me, Utc::now()),
    };
    let status = seen.status();
    let line = if json {
        serde_json::to_string(&status)?
    } else if tmux {
        status.tmux()
    } else {
        status.line()
    };
    println!("{line}");
    Ok(())
}

/// What `work` gives by `deadline`, if it succeeds by then.
async fn within<T>(deadline: tokio::time::Instant, work: impl Future<Output = Result<T>>) -> Option<T> {
    match tokio::time::timeout_at(deadline, work).await {
        Ok(Ok(read)) => Some(read),
        Ok(Err(e)) => {
            tracing::debug!("{e:#}");
            None
        }
        Err(_) => None,
    }
}

/// Read each part at once, keeping those read by `deadline`, then the done states still needed.
async fn read(nats: &crate::connection::Nats<'_>, js: &jetstream::Context, deadline: tokio::time::Instant) -> Seen {
    let me = nats.me.id.clone();
    let meta = thread_meta::open(nats, js).await;
    // One checker, following nothing: the command ends before a grant changes.
    let meta = meta.map(|meta| meta.checking(Some(Arc::new(Checker::new(nats, js)))));
    let reading = async |read: &str| meta.as_ref().map_err(|e| anyhow::anyhow!("reading the {read}: {e:#}"));
    let threads = within(deadline, async {
        let marks = async { reading("marks").await?.marks().await };
        let state = live::state_with(&me, marks.await, SINCE)?;
        let (_, read) = live::tail(js.clone(), Parser::default(), None, SINCE, false).await;
        Ok((state, read?.0))
    });
    let reminders = within(deadline, async { reading("reminders").await?.reminders().await });
    let marker = within(deadline, async { Ok(crate::messages::inbox::Inbox::open(js, &me).await?.marker().await?.0) });
    let humans = within(deadline, crate::people::humans::read(js));
    let approvals = within(deadline, async {
        let stream = js.get_stream(STREAM).await?;
        crate::tools::pending(js, &stream, Utc::now()).await
    });
    let colony = within(deadline, crate::ants::colony::read(js));
    let follows = followed::allowed(nats);
    let consumed = deadline.min(tokio::time::Instant::now() + CONSUMED_WITHIN);
    let done = async {
        let since = SystemTime::now() - SINCE - MARGIN;
        if follows { within(consumed, followed::done_since(js, since)).await } else { None }
    };
    let today = async {
        let now = Utc::now();
        let day = now.format("%Y-%m-%d").to_string();
        let since = now.date_naive().and_time(chrono::NaiveTime::MIN).and_utc();
        let read = async { followed::spent_since(js, &day, SystemTime::from(since) - MARGIN).await };
        let read = if follows { within(consumed, read).await } else { None };
        match read {
            Some(today) => Some(today),
            None => within(deadline, spent_today(js)).await,
        }
    };
    let (threads, reminders, marker, humans, approvals, colony, done, today) =
        futures::join!(threads, reminders, marker, humans, approvals, colony, done, today);
    let parts = Parts { threads, marker, humans, approvals, colony, done, reminders, today };
    let mut seen = Seen::new(parts, &me, Utc::now());
    seen.decide(meta.as_ref().ok(), deadline).await;
    seen
}

/// What each ant spent this UTC day, read ant by ant.
async fn spent_today(js: &jetstream::Context) -> Result<Vec<(UserId, Spent)>> {
    let kv = DirectKv::new(js, None, SESSIONS_BUCKET).await?;
    crate::ants::spend::today(js, &kv).await
}

#[cfg(test)]
mod tests {
    use ants_client::entry::Kind;
    use ants_proto::{Envelope, Permissions, Role, daily_spend_key, subject};
    use futures::{FutureExt as _, StreamExt as _};

    use super::*;
    use crate::connection::Nats;
    use crate::test_support::live::{at, message, user};

    /// Threads alice asked dev-a on, each answered, with a title, and done the odd ones.
    async fn finished_threads(n: usize, nats: &Nats<'_>, js: &jetstream::Context, ant: &jetstream::Context) {
        let meta = thread_meta::open(nats, js).await.unwrap();
        let (alice, dev_a) = (user("alice"), user("dev-a"));
        for i in 0..n {
            let thread = ThreadId::generate();
            let mut last = 0;
            for (js, from, to) in [(js, &alice, &dev_a), (ant, &dev_a, &alice)] {
                let said = Envelope::new(from.clone(), to.clone(), "deploy");
                let said = Envelope { thread_id: thread.clone(), owner: Some(alice.clone()), ..said };
                let sent = js.publish(subject::inbox(to, from), serde_json::to_vec(&said).unwrap().into());
                last = sent.await.unwrap().await.unwrap().sequence;
            }
            meta.set_title(&thread, "Deploy").await.unwrap();
            if i % 2 == 1 {
                assert!(meta.set_done(&thread, last).await.unwrap());
            }
        }
        let kv = DirectKv::new(ant, None, SESSIONS_BUCKET).await.unwrap();
        let today = Utc::now().format("%Y-%m-%d").to_string();
        kv.put(daily_spend_key(&dev_a, &today), r#"{"tokens":10,"cost":1.5}"#).await.unwrap();
    }

    async fn status_of(nats: &Nats<'_>, js: &jetstream::Context) -> Status {
        Box::pin(read(nats, js, tokio::time::Instant::now() + Duration::from_secs(20))).await.status()
    }

    /// The requests of one run, on a server without credentials, which hears them all.
    #[tokio::test]
    async fn the_threads_listed_are_counted_by_no_request_of_their_own() {
        let Some(server) = ants_test_support::NatsServer::start() else { return };
        let alice = user("alice");
        let nats = Nats::new(&server.url, None, None, Some(&alice)).unwrap();
        let (client, js) = nats.connect("test").await.unwrap();
        finished_threads(60, &nats, &js, &js).await;
        let mut asked = client.subscribe("$JS.API.>").await.unwrap();
        client.flush().await.unwrap();
        let status = status_of(&nats, &js).await;
        assert_eq!((status.home.finished, status.spend_today), (Some(30), Some(1.5)), "{status:?}");
        client.flush().await.unwrap();
        let mut subjects = Vec::new();
        while let Some(Some(request)) = asked.next().now_or_never() {
            subjects.push(request.subject.to_string());
        }
        assert!(subjects.len() < 30, "{} requests: {subjects:#?}", subjects.len());
    }

    /// A human's credentials, and those issued before they might follow the threads' entries, tell the same.
    #[tokio::test]
    async fn credentials_that_may_not_follow_the_threads_count_the_same() {
        let Some(server) = crate::test_support::Server::start() else { return };
        let alice = user("alice");
        let new = server.creds_as(&alice, Role::Human);
        let old = server.dir().join("alice-old.creds");
        let mut rights = Permissions::for_user(&alice, Role::Human);
        rights.publish.retain(|subject| !ants_proto::card_rights().contains(subject));
        crate::test_support::issue_with(&server.dir().join("auth"), &alice, Role::Human.into(), rights, &old).unwrap();
        let nats = [&new, &old].map(|creds| Nats::new(&server.url, Some(creds), None, None).unwrap());
        assert_eq!(nats.each_ref().map(followed::allowed), [true, false]);
        let js = nats[0].connect("test").await.unwrap().1;
        let (_, ant) = server.connect(&user("dev-a")).await;
        finished_threads(6, &nats[0], &js, &ant).await;
        for nats in &nats {
            let js = nats.connect("test").await.unwrap().1;
            let status = status_of(nats, &js).await;
            assert_eq!((status.home.finished, status.spend_today), (Some(3), Some(1.5)), "{status:?}");
        }
    }

    /// A dead letter reopens no thread: the mark of one whose messages are older than the window may be too.
    #[test]
    fn a_thread_with_no_message_in_the_window_has_its_done_state_read() {
        let (alice, [old, recent]) = (user("alice"), [(); 2].map(|()| ThreadId::generate()));
        let mut dead = message(1, &old, "alice", "dev-a", "deploy");
        (dead.kind, dead.owner) = (Kind::Dead, Some(alice.clone()));
        let mut asked = message(2, &recent, "alice", "dev-a", "deploy");
        asked.owner = Some(alice.clone());
        let entries = vec![dead, asked, message(3, &recent, "dev-a", "alice", "deployed")];
        let parts = |done| Parts {
            threads: Some((State::new(alice.clone(), SINCE), entries.clone())),
            marker: Some(Default::default()),
            done,
            ..Parts::default()
        };
        assert_eq!(Seen::new(parts(Some(HashMap::new())), &alice, at(3)).undecided(), [old.clone()].into());
        assert_eq!(Seen::new(parts(None), &alice, at(3)).undecided(), [old, recent].into());
    }

    #[test]
    fn what_was_not_read_in_time_shows_as_unknown() {
        let thread = ThreadId::generate();
        let mut opening = message(1, &thread, "alice", "dev-a", "deploy");
        opening.owner = Some(user("alice"));
        let entries = vec![opening, message(2, &thread, "dev-a", "alice", "deployed")];
        let mut scout = crate::test_support::colony::entry("scout", 60, 5, at(0));
        scout.activity = Activity::Working;
        let parts = Parts {
            threads: Some((State::new(user("alice"), SINCE), entries)),
            approvals: Some(Vec::new()),
            colony: Some(vec![scout, crate::test_support::colony::entry("dev-a", 60, 5, at(0))]),
            done: Some(HashMap::new()),
            ..Parts::default()
        };
        let status = Seen::new(parts, &user("alice"), at(3)).status();
        assert_eq!(
            status.line(),
            "0 approve · 0 question · 0 stuck · ? task · ? message · ? mention · ? finished │ ◐ scout │ $? today"
        );
        assert_eq!(status.tmux(), "⚑? ◐1 $?");
        assert_eq!(
            serde_json::to_string(&status).unwrap(),
            r#"{"home":{"approve":0,"question":0,"stuck":0,"task":null,"message":null,"mention":null,"finished":null},"working":["scout"],"spend_today":null}"#
        );

        let nothing = Seen::new(Parts::default(), &user("alice"), at(3)).status();
        assert_eq!(
            nothing.line(),
            "? approve · ? question · ? stuck · ? task · ? message · ? mention · ? finished │ ? working │ $? today"
        );
        assert_eq!(nothing.tmux(), "⚑? ◐? $?");
    }
}
