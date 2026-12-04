//! The people in the nav: the team's other humans, each online while any device of theirs keeps a presence
//! ([`Online`]), with the unread messages they sent the human; and what the direct-message view
//! ([`super::dm`]) reads besides the live feed.

use std::collections::HashSet;

use ants_proto::{PRESENCE_HEARTBEAT, UserId};
use anyhow::{Result, anyhow};
use async_nats::jetstream;
use futures::FutureExt as _;
use futures::future::LocalBoxFuture;
use ratatui::style::{Color, Style};
use ratatui::text::{Line, Span};

use super::dm::{self, Dms};
use super::model::Data;
use super::style;
use crate::live::maybe;
use crate::people::presence::Online;

/// What is known of the other humans.
#[derive(Debug, Default)]
pub struct People {
    /// The humans with a device following, once read; unknown until then, or while the presences cannot be read.
    online: Option<HashSet<UserId>>,
    /// Whether a failure to read the presences was told: only the first is.
    told: bool,
    /// The threads with messages between the human and each other user.
    pub dms: Dms,
}

impl People {
    /// Whether `human` has a device following; None while unknown.
    pub fn online(&self, human: &UserId) -> Option<bool> {
        self.online.as_ref().map(|online| online.contains(human))
    }

    /// Take the presences read: what to tell of a failure, the first time only, as the UI goes on without them.
    pub fn read(&mut self, read: Result<HashSet<UserId>>) -> Option<String> {
        match read {
            Ok(online) => self.online = Some(online),
            Err(e) if !self.told => {
                self.told = true;
                return Some(format!("not showing who is online: {e:#}"));
            }
            Err(e) => tracing::debug!("reading the presences: {e:#}"),
        }
        None
    }
}

/// How a person shows in the nav: online or not, and how many messages from that person the human has not read.
pub fn nav_line(data: &Data, person: &UserId) -> Line<'static> {
    let (mark, color) = match data.people.online(person) {
        Some(true) => ("●", style::CONNECTED),
        Some(false) => ("○", Color::DarkGray),
        None => ("·", Color::DarkGray),
    };
    let mut spans = vec![Span::styled(mark, Style::new().fg(color)), Span::raw(format!(" {person}"))];
    let unread = dm::unread(data, person);
    if unread > 0 {
        spans.push(Span::styled(format!(" {unread}"), Style::new().fg(Color::Yellow).bold()));
    }
    Line::from(spans)
}

/// What [`Io`] read.
pub enum Event {
    /// The humans online, or why they could not be read.
    Online(Result<HashSet<UserId>>),
}

/// The presences followed, tried again every [`PRESENCE_HEARTBEAT`] while they cannot be.
pub struct Io {
    js: jetstream::Context,
    /// Why the presences are not read, to tell once; None when they are.
    refused: Option<String>,
    may_read: bool,
    ticks: tokio::time::Interval,
    opening: Option<LocalBoxFuture<'static, Result<Option<Online>>>>,
    online: Option<Online>,
}

impl Io {
    /// Reading as `me`; `may_read` tells whether its credentials may read every human's presence
    /// ([`crate::people::presence::online_right`]).
    pub fn new(js: jetstream::Context, me: &UserId, may_read: bool) -> Self {
        let refused = (!may_read).then(|| format!("the credentials of {me} may not read humans' presence"));
        let ticks = tokio::time::interval(PRESENCE_HEARTBEAT);
        Self { js, refused, may_read, ticks, opening: None, online: None }
    }

    /// The next thing read. Cancel-safe, so it can race the terminal's keys and the live feed.
    pub async fn next(&mut self) -> Event {
        if let Some(refused) = self.refused.take() {
            return Event::Online(Err(anyhow!(refused)));
        }
        loop {
            tokio::select! {
                _ = self.ticks.tick(), if self.may_read => {
                    self.online.take_if(|online| online.interrupted());
                    if self.online.is_none() && self.opening.is_none() {
                        let js = self.js.clone();
                        self.opening = Some(async move { Online::open(&js).await }.boxed_local());
                    }
                }
                opened = maybe(&mut self.opening) => {
                    self.opening = None;
                    match opened {
                        Ok(Some(online)) => self.online = Some(online),
                        Ok(None) => return Event::Online(Ok(HashSet::new())),
                        Err(e) => return Event::Online(Err(e)),
                    }
                }
                online = next(self.online.as_mut()) => match online {
                    Some(online) => return Event::Online(Ok(online)),
                    None => self.online = None,
                }
            }
        }
    }

    /// Read the presences again now.
    pub fn refresh(&mut self) {
        self.ticks.reset_immediately();
        self.opening = None;
        self.online = None;
    }
}

async fn next(online: Option<&mut Online>) -> Option<HashSet<UserId>> {
    match online {
        Some(online) => online.next().await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use ants_daemon::records::direct_kv::DirectKv;
    use ants_proto::{DeviceId, Following, PRESENCE_BUCKET, PRESENCE_TTL, presence_key};
    use futures::StreamExt as _;

    use super::*;
    use crate::people::presence;
    use crate::test_support::live::user;

    #[test]
    fn presences_are_unknown_until_read_and_a_failure_is_told_once() {
        let mut people = People::default();
        assert_eq!(people.online(&user("bob")), None);
        assert!(people.read(Err(anyhow!("denied"))).is_some_and(|t| t.contains("not showing who is online")));
        assert_eq!(people.read(Err(anyhow!("denied"))), None, "told once");
        people.read(Ok(HashSet::from([user("bob")])));
        assert_eq!((people.online(&user("bob")), people.online(&user("carol"))), (Some(true), Some(false)));
        people.read(Err(anyhow!("timed out")));
        assert_eq!(people.online(&user("bob")), Some(true), "what was read stays");
    }

    /// Wait until `io` tells that `online` are online, within `secs`.
    async fn told(io: &mut Io, secs: u64, online: &[&UserId]) {
        let online: HashSet<UserId> = online.iter().copied().cloned().collect();
        let told = async { while !matches!(io.next().await, Event::Online(Ok(now)) if now == online) {} };
        tokio::time::timeout(Duration::from_secs(secs), told).await.expect("told in time");
    }

    /// The key of the presence of a device of `human`.
    fn key(human: &UserId, device: DeviceId) -> String {
        presence_key(human, &device, Following::Inbox)
    }

    #[tokio::test]
    async fn who_comes_and_goes_shows_at_once_through_one_consumer() {
        let Some(server) = ants_test_support::NatsServer::start() else { return };
        let client = async_nats::connect(&server.url).await.unwrap();
        let js = jetstream::new(client.clone());
        presence::ensure_bucket(&js).await.unwrap();
        let mut created = client.subscribe("$JS.API.CONSUMER.CREATE.KV_ants_presence.>").await.unwrap();
        let mut unnamed = client.subscribe("$JS.API.CONSUMER.CREATE.KV_ants_presence").await.unwrap();
        client.flush().await.unwrap();
        let kv = DirectKv::new(&js, None, PRESENCE_BUCKET).await.unwrap();
        let (alice, bob) = (user("alice"), user("bob"));
        let device = DeviceId::generate();
        kv.put(key(&alice, device), "{}").await.unwrap();
        let mut io = Io::new(js, &alice, true);
        told(&mut io, 5, &[&alice]).await;
        kv.put(key(&bob, device), "{}").await.unwrap();
        told(&mut io, 5, &[&alice, &bob]).await;
        kv.delete(key(&bob, device)).await.unwrap();
        told(&mut io, 5, &[&alice]).await;
        // Alice's device died: gone as the bucket drops its presence, while nothing else is asked.
        told(&mut io, PRESENCE_TTL.as_secs() + 5, &[]).await;
        client.flush().await.unwrap();
        assert!(unnamed.next().now_or_never().is_some() && unnamed.next().now_or_never().is_none(), "one consumer");
        assert!(created.next().now_or_never().is_none(), "one consumer");
    }

    /// A restart of nats-server drops the bucket, held in memory.
    #[tokio::test]
    async fn who_is_online_shows_again_after_the_server_restarts() {
        let Some(mut server) = crate::test_support::Server::start_restartable() else { return };
        let (alice, bob) = (user("alice"), user("bob"));
        let (phone, _) = crate::test_support::presence::device(&server, &alice, "phone").await;
        let (laptop, device) = crate::test_support::presence::device(&server, &bob, "laptop").await;
        presence::ensure_bucket(&laptop).await.unwrap();
        let kv = DirectKv::new(&laptop, None, PRESENCE_BUCKET).await.unwrap();
        kv.put(key(&bob, device), "{}").await.unwrap();
        let mut io = Io::new(phone, &alice, true);
        told(&mut io, 5, &[&bob]).await;
        let log = server.restart_logging();
        let back = async {
            while presence::ensure_bucket(&laptop).await.is_err() || kv.put(key(&bob, device), "{}").await.is_err() {}
        };
        // The bucket is gone, then bob is there again.
        let online = [&bob];
        let ((), ()) = tokio::join!(back, told(&mut io, 40, &online));
        tokio::time::sleep(Duration::from_secs(1)).await;
        let log = std::fs::read_to_string(log).unwrap();
        assert!(log.contains("Server is ready") && !log.contains("Violation"), "{log}");
    }
}
