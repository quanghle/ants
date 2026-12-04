//! [`AdminOp::Restart`]: stop the ant's harnesses, the idle ones at once and the working ones once their current prompt
//! ends ([`Pool::restart`]), or with `now` cancelling those prompts as `ants cancel` does, each message answered with
//! what its prompt wrote so far. A thread's next prompt starts a new harness, which resumes its session.
//!
//! The daemon serving the ant carries the order out ([`Restarts::listen`]) and the outcome, applied with what it did
//! ([`Restarted`]), is recorded once the restart is under way: the idle harnesses stopped, the working ones marked to
//! stop and with `now` their prompts cancelled, not once every one of them stopped. An ant the daemon serves but whose
//! inbox it does not serve now, as while it connects, runs no harness: the order is applied with nothing to stop. An
//! ant the daemon does not serve is refused.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

#[cfg(doc)]
use ants_proto::AdminOp;
use ants_proto::{AdminOrder, AdminOutcome, StatusUpdate, UserId};
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot};

use super::{Orders, applied, refused};
#[cfg(doc)]
use crate::pool::Pool;
use crate::sync::MutexExt as _;

/// What a restart did, the `result` of its outcome.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Restarted {
    /// The idle harnesses stopped at once.
    pub stopped: usize,
    /// The working harnesses, which stop once their current prompt ends.
    pub after_prompt: usize,
    /// The prompts of those cancelled, with `now`.
    #[serde(default)]
    pub cancelled: usize,
}

/// A restart asked of the daemon serving an ant.
#[derive(Debug)]
pub struct Request {
    /// The admin, whom the notice of a cancelled prompt names.
    pub by: UserId,
    /// Cancel the prompts running too.
    pub now: bool,
    /// Where to tell what the restart did.
    pub done: oneshot::Sender<Restarted>,
}

/// The ants a process serves and those that moved away from it, each with where its daemon hears restarts while it serves
/// the ant's inbox; clones share it.
#[derive(Clone, Default)]
pub struct Restarts(Arc<Mutex<HashMap<UserId, Entry>>>);

/// An ant a process serves.
#[derive(Default)]
struct Entry {
    /// Its daemons, more than one while one stopping overlaps the next one, after a reload.
    served: usize,
    /// Where the daemon serving its inbox hears restarts.
    listening: Option<mpsc::UnboundedSender<Request>>,
    /// The connection of that daemon, as the ant, which tells the orders settled on its status
    /// ([`Restarts::settled`]).
    client: Option<async_nats::Client>,
    /// Where it hears the snapshots clones of it ask for ([`crate::clone`]).
    cloning: Option<mpsc::UnboundedSender<crate::clone::Request>>,
    /// Where it hears what is asked of an ant to leave the machine ([`crate::leaving`]).
    leaving: Option<mpsc::UnboundedSender<crate::leaving::Asked>>,
    /// Its daemons waiting for its marker to go ([`crate::leaving::Marker`]), connected no more.
    resting: usize,
    /// Whether it moved to another machine ([`Restarts::left`]): noted also once it is served no more.
    left: bool,
    /// Where it hears the orders about its MCP servers ([`crate::admin::mcp`]).
    mcp: Option<mpsc::UnboundedSender<super::mcp::Request>>,
    /// The trail runs it conducts while it serves the ant's inbox, which orders stop and resume ([`super::trail`]).
    trails: Option<crate::trail::Trails>,
}

impl std::fmt::Debug for Restarts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_set().entries(self.0.locked().keys()).finish()
    }
}

impl PartialEq for Restarts {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for Restarts {}

impl Restarts {
    /// Note `ant` as served until the guard drops.
    #[must_use]
    pub fn serve(&self, ant: &UserId) -> Served {
        self.0.locked().entry(ant.clone()).or_default().served += 1;
        Served { restarts: self.clone(), ant: ant.clone() }
    }

    /// Hear the restarts of `ant` until the guard drops, with `client`, the daemon's connection as the ant, telling the
    /// orders settled meanwhile, if given.
    #[must_use]
    pub fn listen(&self, ant: &UserId, client: Option<&async_nats::Client>) -> Listening {
        let (tx, rx) = mpsc::unbounded_channel();
        let mut restarts = self.0.locked();
        let entry = restarts.entry(ant.clone()).or_default();
        (entry.listening, entry.client) = (Some(tx.clone()), client.cloned());
        Listening { restarts: self.clone(), ant: ant.clone(), tx, rx }
    }

    /// Tell `outcome`, an order to an ant the process serves the inbox of, applied or refused, on the ant's status
    /// ([`StatusUpdate::order_settled`]): nothing for an ant served without, or one pending or held.
    pub fn settled(&self, outcome: &AdminOutcome) {
        let Some((thread, update)) = StatusUpdate::order_settled(outcome) else { return };
        let client = match self.0.locked().get(&outcome.ant) {
            Some(Entry { served: 1.., client: Some(client), .. }) => client.clone(),
            _ => return,
        };
        crate::monitoring::status::publish(&client, &outcome.ant, &thread, update);
    }

    /// Whether the daemon serving `ant` serves its inbox, hearing its restarts.
    #[cfg(test)]
    pub(crate) fn is_listening(&self, ant: &UserId) -> bool {
        self.0.locked().get(ant).is_some_and(|entry| entry.listening.is_some())
    }

    /// Restart the harnesses of `ant` for `by`, cancelling their prompts if `now`, returning what that did once it is
    /// under way; none when the process does not serve `ant`.
    pub async fn restart(&self, ant: &UserId, by: UserId, now: bool) -> Option<Restarted> {
        let tx = match self.0.locked().get(ant) {
            Some(Entry { served: 1.., listening: Some(tx), .. }) => tx.clone(),
            Some(Entry { served: 1.., listening: None, .. }) => return Some(Restarted::default()),
            _ => return None,
        };
        let (done, answer) = oneshot::channel();
        if tx.send(Request { by, now, done }).is_err() {
            return Some(Restarted::default());
        }
        // Unanswered, the daemon stopped serving the inbox, its harnesses with it.
        Some(answer.await.unwrap_or_default())
    }
}

impl Restarts {
    /// Hear the snapshots clones of `ant` ask for until the guard drops.
    #[must_use]
    pub fn listen_clones(&self, ant: &UserId) -> crate::clone::Listening {
        let (tx, rx) = mpsc::unbounded_channel();
        self.0.locked().entry(ant.clone()).or_default().cloning = Some(tx.clone());
        crate::clone::Listening { restarts: self.clone(), ant: ant.clone(), tx, rx }
    }

    /// Whether the daemon serving `ant` serves its inbox, hearing the snapshots clones of it ask for.
    pub(crate) fn hears_clones(&self, ant: &UserId) -> bool {
        matches!(self.0.locked().get(ant), Some(Entry { served: 1.., cloning: Some(_), .. }))
    }

    /// The snapshot of `ant` for a clone named `new`, once the daemon serving its inbox read it; none when the process
    /// serves no inbox of `ant`.
    pub async fn snapshot(&self, ant: &UserId, new: UserId) -> Option<anyhow::Result<crate::clone::Snapshot>> {
        let tx = match self.0.locked().get(ant) {
            Some(Entry { served: 1.., cloning: Some(tx), .. }) => tx.clone(),
            _ => return None,
        };
        let (done, answer) = oneshot::channel();
        tx.send(crate::clone::Request { new, done }).ok()?;
        answer.await.ok()
    }
}

impl Drop for crate::clone::Listening {
    fn drop(&mut self) {
        if let Some(entry) = self.restarts.0.locked().get_mut(&self.ant)
            && entry.cloning.as_ref().is_some_and(|tx| tx.same_channel(&self.tx))
        {
            entry.cloning = None;
        }
    }
}

impl Restarts {
    /// Hear what is asked of `ant` to leave the machine until the guard drops.
    #[must_use]
    pub fn listen_leaving(&self, ant: &UserId) -> crate::leaving::Listening {
        let (tx, rx) = mpsc::unbounded_channel();
        self.0.locked().entry(ant.clone()).or_default().leaving = Some(tx.clone());
        crate::leaving::Listening { restarts: self.clone(), ant: ant.clone(), tx, rx }
    }

    /// What keeps `ant` busy, as the daemon serving its inbox tells, releasing it when nothing does with `release`: none
    /// when the process serves no inbox of `ant`, or stops to meanwhile.
    pub(crate) async fn busy(&self, ant: &UserId, release: Option<crate::leaving::Release>) -> Option<Option<String>> {
        let tx = match self.0.locked().get(ant) {
            Some(Entry { served: 1.., leaving: Some(tx), .. }) => tx.clone(),
            _ => return None,
        };
        let (done, answer) = oneshot::channel();
        tx.send(crate::leaving::Asked { release, done }).ok()?;
        answer.await.ok()
    }

    /// Note `ant`, served, as at rest until the guard drops: its daemon waits for its marker to go.
    #[must_use]
    pub(crate) fn rest(&self, ant: &UserId) -> Resting {
        self.0.locked().entry(ant.clone()).or_default().resting += 1;
        Resting { restarts: self.clone(), ant: ant.clone() }
    }

    /// Whether no daemon of `ant` here is connected for it, each at rest.
    pub(super) fn at_rest(&self, ant: &UserId) -> bool {
        self.0.locked().get(ant).is_none_or(|entry| entry.served == entry.resting)
    }

    /// Note that `ant` moved to another machine.
    pub(super) fn left(&self, ant: &UserId) {
        self.0.locked().entry(ant.clone()).or_default().left = true;
    }

    /// Whether an ant the process served moved to another machine: the host connection has the move to finish, and
    /// takes the order that moves one back, also with no ant left to serve.
    pub fn any_left(&self) -> bool {
        self.0.locked().values().any(|entry| entry.left)
    }
}

/// An ant at rest ([`Restarts::rest`]).
pub(crate) struct Resting {
    restarts: Restarts,
    ant: UserId,
}

impl Drop for Resting {
    fn drop(&mut self) {
        if let Some(entry) = self.restarts.0.locked().get_mut(&self.ant) {
            entry.resting -= 1;
        }
    }
}

impl Drop for crate::leaving::Listening {
    fn drop(&mut self) {
        if let Some(entry) = self.restarts.0.locked().get_mut(&self.ant)
            && entry.leaving.as_ref().is_some_and(|tx| tx.same_channel(&self.tx))
        {
            entry.leaving = None;
        }
    }
}

impl Restarts {
    /// Hear the orders about the MCP servers of `ant` until the guard drops.
    #[must_use]
    pub fn listen_mcp(&self, ant: &UserId) -> super::mcp::Listening {
        let (tx, rx) = mpsc::unbounded_channel();
        self.0.locked().entry(ant.clone()).or_default().mcp = Some(tx.clone());
        super::mcp::Listening { restarts: self.clone(), ant: ant.clone(), tx, rx }
    }

    /// Hand `request` to the daemon serving the inbox of `ant`: none when the process does not serve `ant`, false
    /// when it serves no inbox of it now.
    pub(super) fn mcp(&self, ant: &UserId, request: super::mcp::Request) -> Option<bool> {
        match self.0.locked().get(ant) {
            Some(Entry { served: 1.., mcp: Some(tx), .. }) => Some(tx.send(request).is_ok()),
            Some(Entry { served: 1.., .. }) => Some(false),
            _ => None,
        }
    }
}

impl Restarts {
    /// Have the orders about the trail runs of `ant` reach them through `trails` until the guard drops.
    #[must_use]
    pub fn conduct(&self, ant: &UserId, trails: &crate::trail::Trails) -> super::trail::Conducted {
        self.0.locked().entry(ant.clone()).or_default().trails = Some(trails.clone());
        super::trail::Conducted { restarts: self.clone(), ant: ant.clone(), trails: trails.clone() }
    }

    /// How the process stands with the trail runs of `ant`.
    pub(super) fn conductor(&self, ant: &UserId) -> super::trail::Conductor {
        use super::trail::Conductor;
        match self.0.locked().get(ant) {
            Some(Entry { served: 1.., trails: Some(trails), .. }) => Conductor::Ready(trails.clone()),
            Some(Entry { served: 1.., listening: Some(_), .. }) => Conductor::NoTrails,
            Some(Entry { served: 1.., .. }) => Conductor::Starting,
            _ => Conductor::Unserved,
        }
    }
}

impl Drop for super::trail::Conducted {
    fn drop(&mut self) {
        if let Some(entry) = self.restarts.0.locked().get_mut(&self.ant)
            && entry.trails.as_ref().is_some_and(|trails| trails.same(&self.trails))
        {
            entry.trails = None;
        }
    }
}

impl Drop for super::mcp::Listening {
    fn drop(&mut self) {
        if let Some(entry) = self.restarts.0.locked().get_mut(&self.ant)
            && entry.mcp.as_ref().is_some_and(|tx| tx.same_channel(&self.tx))
        {
            entry.mcp = None;
        }
    }
}

/// An ant noted as served ([`Restarts::serve`]).
pub struct Served {
    restarts: Restarts,
    ant: UserId,
}

impl Drop for Served {
    fn drop(&mut self) {
        let mut restarts = self.restarts.0.locked();
        if let Some(entry) = restarts.get_mut(&self.ant) {
            entry.served -= 1;
            if entry.served == 0 && !entry.left {
                restarts.remove(&self.ant);
            }
        }
    }
}

/// The restarts of an ant, heard while its daemon serves its inbox ([`Restarts::listen`]).
pub struct Listening {
    restarts: Restarts,
    ant: UserId,
    tx: mpsc::UnboundedSender<Request>,
    rx: mpsc::UnboundedReceiver<Request>,
}

impl Listening {
    /// The next restart asked for.
    pub async fn next(&mut self) -> Request {
        match self.rx.recv().await {
            Some(request) => request,
            None => std::future::pending().await,
        }
    }
}

impl Drop for Listening {
    fn drop(&mut self) {
        if let Some(entry) = self.restarts.0.locked().get_mut(&self.ant)
            && entry.listening.as_ref().is_some_and(|tx| tx.same_channel(&self.tx))
        {
            (entry.listening, entry.client) = (None, None);
        }
    }
}

pub(super) async fn apply(orders: &Orders, order: &AdminOrder, now: bool) -> AdminOutcome {
    match orders.restarts.restart(&order.ant, order.admin.clone(), now).await {
        Some(restarted) => applied(order, Some(serde_json::to_value(restarted).expect("a restart serializes"))),
        None => refused(order, &format!("machine {} serves no ant {}", orders.machine, order.ant)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_restart_reaches_the_daemon_serving_the_ant_s_inbox() {
        let (restarts, dev_a, alice) = (Restarts::default(), "dev-a".parse().unwrap(), "alice".parse().unwrap());
        assert_eq!(restarts.restart(&dev_a, alice, false).await, None, "not served");
        let served = restarts.serve(&dev_a);
        let alice: UserId = "alice".parse().unwrap();
        let idle = restarts.restart(&dev_a, alice.clone(), true).await;
        assert_eq!(idle, Some(Restarted::default()), "no inbox served, no harness");
        let mut listening = restarts.listen(&dev_a, None);
        let daemon = async {
            let request = listening.next().await;
            assert_eq!((&request.by, request.now), (&alice, true));
            request.done.send(Restarted { stopped: 1, after_prompt: 2, cancelled: 2 }).unwrap();
        };
        let (restarted, ()) = tokio::join!(restarts.restart(&dev_a, alice.clone(), true), daemon);
        assert_eq!(restarted, Some(Restarted { stopped: 1, after_prompt: 2, cancelled: 2 }));
        drop(listening);
        assert_eq!(restarts.restart(&dev_a, alice.clone(), false).await, Some(Restarted::default()));
        let next = restarts.serve(&dev_a);
        drop(served);
        assert_eq!(restarts.restart(&dev_a, alice.clone(), false).await, Some(Restarted::default()), "still served");
        drop(next);
        assert_eq!(restarts.restart(&dev_a, alice, false).await, None);
    }
}
