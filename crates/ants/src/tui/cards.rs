//! What `ants chat` shows of the threads besides their messages: each thread's shared title, done state and TL;DR and
//! the human's snoozes in ants_threads, and what the ants spent on it since a human's last message, and in the UTC day,
//! in ants_sessions. All but the human's own entries are followed ([`followed`]) rather than read thread by thread.

mod followed;

use std::collections::{HashMap, HashSet};
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use ants_daemon::limits::caps::Spent;
use ants_daemon::records::direct_kv::DirectKv;
use ants_proto::{Acting, Reminders, SESSIONS_BUCKET, ThreadDone, ThreadId, ThreadSnoozes, ThreadSummary, UserId};
use anyhow::{Context as _, Result, anyhow};
use async_nats::connection::State;
use async_nats::jetstream;
use chrono::Utc;
use futures::future::LocalBoxFuture;
use futures::{FutureExt as _, StreamExt as _};
use tokio::time::Instant;

use self::followed::{Change, Followed, Shown};
use crate::live::maybe;
use crate::threads::thread_meta::{self, Meta};

/// How often the human's snoozes and reminders are read, and the spend followed is shown.
const EVERY: Duration = Duration::from_secs(10);
/// How often, while they cannot be followed, the titles, done states, TL;DRs and spend are read thread by thread and
/// following them is tried again.
const UNFOLLOWED: Duration = Duration::from_secs(60);
/// How soon after it was last tried following is tried again, once it was interrupted.
const AGAIN: Duration = Duration::from_secs(5);

/// What was read of the threads besides their messages.
#[derive(Debug, Default)]
pub struct Cards {
    /// Each thread's title a human set, opened where sealed, else `[sealed]`, as `ants thread list` shows it.
    pub titles: HashMap<ThreadId, String>,
    /// Each thread's done state, whether or not a message since reopened it.
    pub done: HashMap<ThreadId, ThreadDone>,
    /// What the `on_behalf_of` of each done state claiming one came to ([`crate::people::behalf::Checker`]).
    pub done_acting: HashMap<ThreadId, Acting>,
    pub tldr: HashMap<ThreadId, ThreadSummary>,
    /// Whether the TL;DRs were read once.
    pub tldr_read: bool,
    /// What each ant spent on each thread since a human's last message there.
    pub spend: HashMap<ThreadId, Vec<(UserId, Spent)>>,
    /// What each ant spent that UTC day, once read.
    pub today: Option<Vec<(UserId, Spent)>>,
    /// The threads the human snoozed on home.
    pub snoozed: ThreadSnoozes,
    /// The human's reminders.
    pub reminders: Reminders,
    /// Why the last read failed, to tell only once.
    pub failed: Vec<String>,
}

impl Cards {
    /// What the ants spent on `thread` since a human's last message there, if anything is stored.
    pub fn spent(&self, thread: &ThreadId) -> Option<Spent> {
        let by = self.spend.get(thread)?;
        let mut total = Spent::default();
        by.iter().for_each(|(_, s)| total += *s);
        Some(total)
    }

    /// What `ant` spent on `thread` since a human's last message there, if anything is stored.
    pub fn spent_by(&self, thread: &ThreadId, ant: &UserId) -> Option<Spent> {
        self.spend.get(thread)?.iter().find(|(a, _)| a == ant).map(|(_, s)| *s)
    }

    /// What the ants spent that UTC day, once read.
    pub fn today(&self) -> Option<Spent> {
        let mut total = Spent::default();
        self.today.as_ref()?.iter().for_each(|(_, s)| total += *s);
        Some(total)
    }

    /// Who marked a thread `done`: an assistant for its human as [`Acting::label`] names it, a claim not checked
    /// forged.
    pub fn done_by(&self, done: &ThreadDone) -> String {
        let acting = match &done.on_behalf_of {
            None => Acting::Own,
            Some(human) => {
                self.done_acting.get(&done.thread_id).cloned().unwrap_or_else(|| Acting::Forged(human.clone()))
            }
        };
        acting.label(done.by.as_str())
    }

    /// Take `read`, keeping what an unread part had; the reasons of the parts that failed, if they changed.
    pub fn take(&mut self, read: Read) -> Option<String> {
        let mut failed = Vec::new();
        match read.meta {
            Ok((done, tldr)) => {
                (self.done, self.tldr, self.tldr_read) = (done, tldr, true);
                self.done_acting = read.done_acting;
            }
            Err(e) => failed.push(format!("reading the done states and TL;DRs: {e:#}")),
        }
        match read.titles {
            Ok(titles) => self.titles = titles,
            Err(e) => failed.push(format!("reading the titles: {e:#}")),
        }
        match read.spend {
            Ok(spend) => self.spend = spend,
            Err(e) => failed.push(format!("reading the spend: {e:#}")),
        }
        match read.today {
            Ok(today) => self.today = Some(today),
            Err(e) => failed.push(format!("reading the spend: {e:#}")),
        }
        match read.reminders {
            Ok(mut reminders) => {
                self.snoozed = std::mem::take(&mut reminders.snoozed);
                self.reminders = reminders;
            }
            Err(e) => failed.push(format!("reading the reminders and snoozes: {e:#}")),
        }
        failed.dedup();
        if failed == self.failed {
            return None;
        }
        self.failed = failed;
        (!self.failed.is_empty()).then(|| self.failed.join("; "))
    }
}

/// One read: each part, or why it failed.
pub struct Read {
    pub titles: Result<HashMap<ThreadId, String>>,
    pub meta: Result<(HashMap<ThreadId, ThreadDone>, HashMap<ThreadId, ThreadSummary>)>,
    /// What the claims of the done states read came to.
    pub done_acting: HashMap<ThreadId, Acting>,
    pub spend: Result<HashMap<ThreadId, Vec<(UserId, Spent)>>>,
    pub today: Result<Vec<(UserId, Spent)>>,
    /// The human's due times, its snoozes taken into [`Cards::snoozed`].
    pub reminders: Result<Reminders>,
}

/// Where the reads go: the titles bucket's [`Meta`], and the sessions bucket.
#[derive(Clone)]
pub struct Source {
    js: jetstream::Context,
    /// Why there is none, when ants_threads cannot be read.
    meta: Result<Rc<Meta>, String>,
    sessions: Result<DirectKv, String>,
    /// Whether the credentials may follow the threads' entries ([`ants_proto::card_rights`]).
    follows: bool,
    /// What checks the claims of the done states, marks and snoozes an assistant set for its human.
    behalf: Arc<crate::people::behalf::Checker>,
}

impl Source {
    pub async fn open(nats: &crate::connection::Nats<'_>, js: &jetstream::Context) -> Self {
        let meta = thread_meta::open(nats, js).await.map(Rc::new).map_err(|e| format!("{e:#}"));
        let sessions = DirectKv::new(js, None, SESSIONS_BUCKET).await.map_err(|e| format!("{e:#}"));
        let behalf = Arc::new(crate::people::behalf::Checker::new(nats, js));
        let follows = meta.is_ok() && ants_proto::card_rights().iter().all(|right| nats.rights.may_publish(right));
        Self { js: js.clone(), meta, sessions, follows, behalf }
    }

    /// The source, checking claims with `behalf` rather than a checker of its own.
    pub fn checking(self, behalf: Option<Arc<crate::people::behalf::Checker>>) -> Self {
        let behalf = behalf.unwrap_or(self.behalf);
        let meta =
            self.meta.map(|m| Rc::try_unwrap(m).map_or_else(|m| m, |m| Rc::new(m.checking(Some(behalf.clone())))));
        Self { behalf, meta, ..self }
    }

    /// Read what there is of `threads`, a request for each key of each: their titles, done states and TL;DRs, what was
    /// spent on them, that day's spend, and the human's snoozes and reminders.
    pub async fn read(self, threads: HashSet<ThreadId>) -> Read {
        let titles = async {
            let titles = self.meta.as_ref().map_err(|e| anyhow!("{e}"))?.titles(&threads).await?;
            Ok(titles.into_iter().map(|(thread, title)| (thread, title.title)).collect())
        };
        let meta = async {
            let meta = self.meta.as_ref().map_err(|e| anyhow!("{e}"))?;
            let done = meta.dones(&threads).await?;
            let reads = futures::stream::iter(&threads).map(async |t| meta.summary(t).await).buffer_unordered(16);
            let read: Vec<Result<Option<ThreadSummary>>> = reads.collect().await;
            let mut tldr = HashMap::new();
            for summary in read {
                if let Some(summary) = summary? {
                    tldr.insert(summary.thread_id.clone(), summary);
                }
            }
            Ok((done, tldr))
        };
        let spend = async {
            let kv = self.sessions.as_ref().map_err(|e| anyhow!("{e}"))?;
            crate::ants::spend::on_threads(&self.js, kv, &threads).await.context("per thread")
        };
        let today = async {
            let kv = self.sessions.as_ref().map_err(|e| anyhow!("{e}"))?;
            crate::ants::spend::today(&self.js, kv).await.context("of the day")
        };
        let (titles, meta, spend, today, reminders) = futures::join!(titles, meta, spend, today, self.reminders());
        let done_acting = self.done_acting(meta.iter().flat_map(|(done, _)| done.values())).await;
        Read { titles, meta, done_acting, spend, today, reminders }
    }

    /// What `shown`, as followed, reads as, with the human's snoozes and `reminders`.
    async fn shown(self, shown: Shown, reminders: Result<Reminders>) -> Read {
        let Shown { titles: stored, tldr, done, spend, today } = shown;
        let mut titles = HashMap::new();
        if let Ok(meta) = &self.meta {
            for title in stored {
                if let Some(title) = meta.read_title(title).await {
                    titles.insert(title.thread_id, title.title);
                }
            }
        }
        let done_acting = self.done_acting(done.values()).await;
        Read { titles: Ok(titles), meta: Ok((done, tldr)), done_acting, spend: Ok(spend), today: Ok(today), reminders }
    }

    async fn reminders(&self) -> Result<Reminders> {
        self.meta.as_ref().map_err(|e| anyhow!("{e}"))?.reminders().await
    }

    /// What the claim of each of `dones` claiming a human came to.
    async fn done_acting(&self, dones: impl Iterator<Item = &ThreadDone>) -> HashMap<ThreadId, Acting> {
        let mut acting = HashMap::new();
        for done in dones.filter(|d| d.on_behalf_of.is_some()) {
            let came_to = self.behalf.check(&done.by, done.on_behalf_of.as_ref()).await;
            acting.insert(done.thread_id.clone(), came_to);
        }
        acting
    }
}

/// Brings a [`Read`] every while, and at once as a thread not read yet is listed or what is said of a thread changes: of
/// the entries followed, or else read every [`UNFOLLOWED`].
pub struct Io {
    source: Source,
    /// The threads to read.
    threads: HashSet<ThreadId>,
    /// The threads the last read started with.
    read_threads: HashSet<ThreadId>,
    every: tokio::time::Interval,
    wanted: bool,
    opening: Option<LocalBoxFuture<'static, Result<Followed>>>,
    followed: Option<Followed>,
    /// When following is tried next, without it.
    follow_at: Instant,
    /// Whether following was possible once: it is tried again after [`AGAIN`] then.
    follows: bool,
    /// Whether failing to follow was told: only the first failure is.
    told: bool,
    /// The human's snoozes and reminders, read before the entries followed are taken: a change the human made before the
    /// read was asked for was delivered by then.
    reminders: Option<LocalBoxFuture<'static, Result<Reminders>>>,
    read: Option<LocalBoxFuture<'static, Read>>,
}

impl Io {
    pub fn new(source: Source) -> Self {
        Self {
            source,
            threads: HashSet::new(),
            read_threads: HashSet::new(),
            every: tokio::time::interval(EVERY),
            wanted: false,
            opening: None,
            followed: None,
            follow_at: Instant::now(),
            follows: false,
            told: false,
            reminders: None,
            read: None,
        }
    }

    /// Read `threads` from now on, at once if any was not read yet.
    pub fn threads<'a>(&mut self, threads: impl IntoIterator<Item = &'a ThreadId>) {
        let threads: HashSet<ThreadId> = threads.into_iter().cloned().collect();
        if threads != self.threads {
            self.wanted |= !threads.is_subset(&self.read_threads);
            self.threads = threads;
        }
    }

    /// Read again at once.
    pub fn refresh(&mut self) {
        self.wanted = true;
    }

    /// The next read. Cancel-safe, so it can race the terminal's keys and the live feed.
    pub async fn next(&mut self) -> Read {
        loop {
            if self.followed.is_none() && self.opening.is_none() && self.may_follow() {
                let (js, follows) = (self.source.js.clone(), self.source.follows);
                let open = async move {
                    anyhow::ensure!(follows, "credentials issued by an older ants may not follow them: renew them");
                    Followed::open(js).await
                };
                self.opening = Some(open.boxed_local());
            }
            if self.wanted && self.opening.is_none() && self.reminders.is_none() && self.read.is_none() {
                self.start();
            }
            tokio::select! {
                _ = self.every.tick() => {
                    self.followed.take_if(|followed| followed.interrupted());
                    self.wanted |= self.followed.is_some();
                }
                opened = maybe(&mut self.opening) => {
                    self.opening = None;
                    self.wanted = true;
                    self.followed = self.opened(opened);
                }
                change = next_change(self.followed.as_mut()) => match change {
                    Change::Told => self.wanted = true,
                    Change::Taken => {}
                    Change::Ended => self.followed = None,
                },
                reminders = maybe(&mut self.reminders) => {
                    self.reminders = None;
                    match &self.followed {
                        Some(followed) => {
                            let today = Utc::now().format("%Y-%m-%d").to_string();
                            let shown = followed.shown(&self.read_threads, &today);
                            self.read = Some(self.source.clone().shown(shown, reminders).boxed_local());
                        }
                        None => self.wanted = true,
                    }
                }
                read = maybe(&mut self.read) => {
                    self.read = None;
                    return read;
                }
            }
        }
    }

    /// Whether to try following now; never while disconnected, which would only time out.
    fn may_follow(&self) -> bool {
        Instant::now() >= self.follow_at && self.source.js.client().connection_state() == State::Connected
    }

    /// What was `opened` to follow, saying once why nothing was.
    fn opened(&mut self, opened: Result<Followed>) -> Option<Followed> {
        let e = match opened {
            Ok(followed) => {
                self.follows = true;
                self.follow_at = Instant::now() + AGAIN;
                return Some(followed);
            }
            Err(e) => e,
        };
        self.follow_at = Instant::now() + if self.follows { AGAIN } else { UNFOLLOWED };
        if std::mem::replace(&mut self.told, true) {
            tracing::debug!("not following the threads' titles and spend: {e:#}");
        } else {
            tracing::warn!("reading the threads' titles and spend one by one, each minute: {e:#}");
        }
        None
    }

    /// Start a read, unless the entries stored before following them are still coming.
    fn start(&mut self) {
        if self.followed.as_mut().is_some_and(|followed| !followed.complete()) {
            return;
        }
        self.wanted = false;
        self.read_threads.clone_from(&self.threads);
        let source = self.source.clone();
        if self.followed.is_some() {
            self.reminders = Some(async move { source.reminders().await }.boxed_local());
        } else {
            self.read = Some(source.read(self.threads.clone()).boxed_local());
        }
    }
}

async fn next_change(followed: Option<&mut Followed>) -> Change {
    match followed {
        Some(followed) => followed.next().await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use ants_proto::{Role, THREADS_BUCKET, ThreadTitle, thread_spend_key};

    use super::*;
    use crate::connection::Nats;
    use crate::test_support::live::user;

    /// Read until `shown` holds of what is read, within `secs`.
    async fn read_until(io: &mut Io, secs: u64, shown: impl Fn(&Read) -> bool) -> Read {
        let read = async {
            loop {
                let read = io.next().await;
                if shown(&read) {
                    return read;
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(secs), read).await.expect("shown in time")
    }

    fn titled(read: &Read, thread: &ThreadId, title: &str) -> bool {
        read.titles.as_ref().is_ok_and(|titles| titles.get(thread).is_some_and(|t| t == title))
    }

    #[tokio::test]
    async fn threads_are_shown_and_their_changes_at_once_by_no_request_of_their_own() {
        let Some(server) = ants_test_support::NatsServer::start() else { return };
        let alice = user("alice");
        let nats = Nats::new(&server.url, None, None, Some(&alice)).unwrap();
        let (client, js) = nats.connect("test").await.unwrap();
        let sessions = js.get_key_value(SESSIONS_BUCKET).await.unwrap();
        let meta = thread_meta::open(&nats, &js).await.unwrap();
        let threads: Vec<ThreadId> = (0..40).map(|_| ThreadId::generate()).collect();
        for thread in &threads {
            meta.put_title(&ThreadTitle::new(thread.clone(), "Deploy", alice.clone()).unwrap()).await.unwrap();
            let spent = r#"{"tokens":10,"cost":0.5,"total":{"tokens":30,"cost":1.0}}"#;
            sessions.put(thread_spend_key(&user("dev-a"), thread), spent.into()).await.unwrap();
        }
        meta.set_done(&threads[0], 7).await.unwrap();

        let source = Source::open(&nats, &js).await;
        let mut gets = client.subscribe("$JS.API.DIRECT.GET.>").await.unwrap();
        client.flush().await.unwrap();
        let mut io = Io::new(source);
        io.threads(&threads);
        let read = read_until(&mut io, 5, |read| read.titles.as_ref().is_ok_and(|t| t.len() == threads.len())).await;
        let (done, _) = read.meta.unwrap();
        assert_eq!(done.keys().collect::<Vec<_>>(), [&threads[0]]);
        assert_eq!(read.spend.unwrap().len(), threads.len());

        meta.put_title(&ThreadTitle::new(threads[3].clone(), "Roll back", alice).unwrap()).await.unwrap();
        // Well before the next read due.
        read_until(&mut io, 5, |read| titled(read, &threads[3], "Roll back")).await;
        client.flush().await.unwrap();
        let mut asked = Vec::new();
        while let Some(Some(get)) = gets.next().now_or_never() {
            asked.push(get.subject.to_string());
        }
        let of_threads = |s: &&String| [THREADS_BUCKET, SESSIONS_BUCKET].iter().any(|b| s.contains(b));
        assert!(asked.iter().filter(of_threads).count() < 10, "of {} threads: {asked:#?}", threads.len());
    }

    #[tokio::test]
    async fn a_human_s_credentials_follow_the_threads_past_a_restart_of_the_server() {
        let Some(mut server) = crate::test_support::Server::start_restartable() else { return };
        let alice = user("alice");
        let creds = server.creds_as(&alice, Role::Human);
        let nats = Nats::new(&server.url, Some(&creds), None, None).unwrap();
        let (_, js) = nats.connect("test").await.unwrap();
        let meta = thread_meta::open(&nats, &js).await.unwrap();
        let thread = ThreadId::generate();
        let title = |text: &str| ThreadTitle::new(thread.clone(), text, alice.clone()).unwrap();
        meta.put_title(&title("Deploy")).await.unwrap();

        let source = Source::open(&nats, &js).await;
        assert!(source.follows);
        let mut io = Io::new(source);
        io.threads([&thread]);
        read_until(&mut io, 5, |read| titled(read, &thread, "Deploy")).await;
        assert!(io.followed.is_some());

        server.stop();
        let (conf, log) = (server.dir().join("nats.conf"), server.dir().join("server.log"));
        let with_log = format!("{}\nlog_file: {log:?}\n", std::fs::read_to_string(&conf).unwrap());
        std::fs::write(&conf, with_log).unwrap();
        server.start_again();
        let put = async || while meta.put_title(&title("Roll back")).await.is_err() {};
        let (_, read) = tokio::join!(put(), read_until(&mut io, 40, |read| titled(read, &thread, "Roll back")));
        assert!(io.followed.is_some() && read.spend.is_ok());
        let log = std::fs::read_to_string(&log).unwrap();
        assert!(log.contains("Server is ready") && !log.contains("Violation"), "{log}");
    }

    #[test]
    fn a_failed_read_keeps_what_was_read_and_tells_once() {
        let thread = ThreadId::generate();
        let mut cards = Cards::default();
        let spent = Spent { tokens: 10, cost: 0.25 };
        let ok = || Read {
            titles: Ok(HashMap::new()),
            meta: Ok((HashMap::new(), HashMap::new())),
            done_acting: HashMap::new(),
            spend: Ok([(thread.clone(), vec![(user("dev-a"), spent), (user("dev-b"), spent)])].into()),
            today: Ok(vec![(user("dev-a"), spent)]),
            reminders: Ok(Reminders::default()),
        };
        assert_eq!(cards.take(ok()), None);
        assert_eq!(cards.spent(&thread), Some(Spent { tokens: 20, cost: 0.5 }));
        assert_eq!(cards.spent_by(&thread, &user("dev-b")), Some(spent));
        assert_eq!(cards.today().map(|s| s.tokens), Some(10));
        let failing = || Read { spend: Err(anyhow!("no bucket")), ..ok() };
        assert_eq!(cards.take(failing()).as_deref(), Some("reading the spend: no bucket"));
        assert_eq!(cards.take(failing()), None, "told once");
        assert_eq!(cards.spent(&thread).map(|s| s.tokens), Some(20), "kept");
        assert_eq!(cards.take(ok()), None);
        assert!(cards.failed.is_empty());
    }
}
