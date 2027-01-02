//! Native bus adapter for chat credentials.
use crate::credentials::approver::{self, Approver};
use crate::live::maybe;
use crate::{ants::machines, auth};
use ants_proto::JsDomain;
pub use ants_tui::credentials::Asked;
pub use ants_tui::credentials::Event;
pub use ants_tui::credentials::Holder;
pub use ants_tui::credentials::Order;
use anyhow::Result;
use async_nats::jetstream;
use futures::FutureExt as _;
use futures::future::LocalBoxFuture;
use std::cell::RefCell;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::time::Duration;
use tokio::time::Instant;
const GATHER_EVERY: Duration = Duration::from_secs(15);

type Connected = Rc<RefCell<Option<(Rc<Approver>, Instant)>>>;

/// The gatherings of the requests and the orders, where the account key is on this machine.
pub struct Io {
    /// Where the record of the machine holding the account key is read.
    js: jetstream::Context,
    url: String,
    domain: Option<JsDomain>,
    /// The auth directory holding the account key; None when it is not on this machine.
    dir: Option<PathBuf>,
    /// How long each gathering listens.
    listen: Duration,
    every: tokio::time::Interval,
    connected: Connected,
    gather: Option<LocalBoxFuture<'static, Event>>,
    order: Option<LocalBoxFuture<'static, Event>>,
}

impl Io {
    /// The requests over the server at `url`, for the hub's JetStream `domain`, with the account key in the auth
    /// directory `team` if it is there, each gathering listening `listen`; and where the account key is. Where it is
    /// not, each gathering reads instead which machine holds it, through `js`.
    pub fn new(
        js: jetstream::Context,
        url: &str,
        domain: Option<JsDomain>,
        team: Result<PathBuf>,
        listen: Duration,
    ) -> (Self, Holder) {
        let holder = match team {
            Ok(dir) => match auth::account_key(&dir) {
                Ok(_) => Holder::Here(dir),
                Err(_) => Holder::Elsewhere(format!("not in {}", dir.display())),
            },
            Err(e) => Holder::Elsewhere(format!("{e:#}")),
        };
        let dir = match &holder {
            Holder::Here(dir) => Some(dir.clone()),
            Holder::Elsewhere(_) | Holder::Remote => None,
        };
        let every = tokio::time::interval(GATHER_EVERY);
        let io = Self {
            js,
            url: url.to_owned(),
            domain,
            dir,
            listen,
            every,
            connected: Connected::default(),
            gather: None,
            order: None,
        };
        (io, holder)
    }

    /// The next gathering or order done. Cancel-safe, so it can race the terminal's keys and the live feed.
    pub async fn next(&mut self) -> Event {
        loop {
            tokio::select! {
                _ = self.every.tick() => {
                    if self.gather.is_none() {
                        self.start_gather();
                    }
                }
                event = maybe(&mut self.gather) => {
                    self.gather = None;
                    return event;
                }
                event = maybe(&mut self.order) => {
                    self.order = None;
                    self.start_gather();
                    return event;
                }
            }
        }
    }

    /// Gather again now.
    pub fn refresh(&mut self) {
        self.start_gather();
    }

    fn start_gather(&mut self) {
        let Some(dir) = self.dir.clone() else {
            let js = self.js.clone();
            self.gather = Some(
                async move {
                    let holder = machines::holder(&js)
                        .await
                        .inspect_err(|e| tracing::debug!("reading the account key's holder: {e:#}"));
                    Event::Registered(holder.ok().flatten())
                }
                .boxed_local(),
            );
            return;
        };
        let approver = self.approver(dir);
        self.gather = Some(
            async move {
                let gathered = async {
                    let approver = approver.await?;
                    let (enrolls, renewals) = futures::try_join!(approver.pending(None), approver.renewals(None))?;
                    let mut asked: Vec<Asked> = enrolls.into_iter().map(Asked::Enroll).collect();
                    asked.extend(renewals.into_iter().map(Asked::Renew));
                    asked.sort_by_key(Asked::sent_at);
                    anyhow::Ok(asked)
                };
                Event::Heard(gathered.await.map_err(|e| format!("{e:#}")))
            }
            .boxed_local(),
        );
    }

    /// Carry `order` out, unless another one runs; whether it starts.
    pub fn order(&mut self, order: Order) -> bool {
        if self.order.is_some() {
            return false;
        }
        let Some(dir) = self.dir.clone() else {
            self.order = Some(
                std::future::ready(Event::Done(order, Err("the account key is not on this machine".to_owned())))
                    .boxed_local(),
            );
            return true;
        };
        let approver = self.approver(dir.clone());
        self.order = Some(
            async move {
                let done = async { Self::carry_out(&*approver.await?, &dir, &order).await };
                let done = done.await.map_err(|e| format!("{}: {e:#}", order.describe()));
                Event::Done(order, done)
            }
            .boxed_local(),
        );
        true
    }

    /// Carry `order` out with `approver`, the credentials in `dir`; what was done.
    async fn carry_out(approver: &Approver, dir: &Path, order: &Order) -> Result<String> {
        Ok(match order {
            Order::Approve(ant, key) => {
                let approved = approver.approve(dir, ant, Some(key)).await?;
                let mut done = match approved.leaf {
                    Some(leaf) => format!("{ant} approved, through the leaf node of {}", leaf.machine),
                    None => format!("{ant} approved"),
                };
                if let Some(host) = approved.host {
                    done = format!("{done}; {}", host.describe());
                }
                done
            }
            Order::Reject(ant, key) => {
                approver.reject(ant, Some(key), None).await?;
                format!("{ant} rejected")
            }
            Order::Renew(name, key) => {
                let (_, renewed) = approver.renew(dir, name, Some(key)).await?;
                format!(
                    "{} renewed; once the new credentials are in use, retire the earlier key: `ants-server auth revoke --key \
                     {} --earlier`, then `ants-server auth push`",
                    renewed.finding.holder(),
                    renewed.previous
                )
            }
            Order::Device(_, _) | Order::Fresh(_, _, _) => {
                anyhow::bail!("device registrations are answered by the independent HTTP chat")
            }
        })
    }

    /// The connection to the server, made afresh once older than [`approver::AUTO_RECONNECT`], as its credentials last
    /// only a while.
    fn approver(&self, dir: PathBuf) -> LocalBoxFuture<'static, Result<Rc<Approver>>> {
        let (connected, url, domain, listen) =
            (self.connected.clone(), self.url.clone(), self.domain.clone(), self.listen);
        async move {
            if let Some((approver, at)) = connected.borrow().as_ref()
                && at.elapsed() < approver::AUTO_RECONNECT
            {
                return Ok(approver.clone());
            }
            let approver = Rc::new(Approver::connect(&url, &dir, domain.as_ref(), listen).await?);
            *connected.borrow_mut() = Some((approver.clone(), Instant::now()));
            Ok(approver)
        }
        .boxed_local()
    }
}

#[cfg(test)]
mod tests;
