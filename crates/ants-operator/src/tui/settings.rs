//! Native bus adapter for chat settings.
use crate::admin::orders::{self};
use crate::admin::settings::{self};
use crate::connection::Reach;
use crate::live::maybe;
use ants_proto::UserId;
pub use ants_tui::settings::Ask;
pub use ants_tui::settings::Event;
use ants_tui::settings::Reading;
pub use ants_tui::settings::Sent;
use async_nats::jetstream;
use futures::FutureExt as _;
use futures::future::LocalBoxFuture;
use std::time::Duration;
const LIST_EVERY: Duration = Duration::from_secs(10);

pub struct Io {
    js: jetstream::Context,
    reach: Reach,
    watched: Option<UserId>,
    /// The ant whose settings [`Io::read`] reads, if it reads any rather than its orders.
    reading: Option<UserId>,
    replaced: Vec<UserId>,
    every: tokio::time::Interval,
    read: Option<LocalBoxFuture<'static, Event>>,
    set: Option<LocalBoxFuture<'static, Event>>,
    queued: std::collections::VecDeque<Ask>,
}

impl Io {
    #[cfg(test)]
    pub(super) fn queued_len(&self) -> usize {
        self.queued.len()
    }

    pub fn new(nats: &crate::connection::Nats<'_>, js: jetstream::Context) -> Self {
        let every = tokio::time::interval(LIST_EVERY);
        Self {
            js,
            reach: nats.reach(),
            watched: None,
            reading: None,
            replaced: Vec::new(),
            every,
            read: None,
            set: None,
            queued: std::collections::VecDeque::new(),
        }
    }

    /// The next read or order's outcome. Cancel-safe, so it can race the terminal's keys and the live feed.
    pub async fn next(&mut self) -> Event {
        loop {
            if self.set.is_none()
                && let Some(ask) = self.queued.pop_front()
            {
                self.ask(ask);
            }
            tokio::select! {
                _ = self.every.tick() => {
                    if self.read.is_none() && let Some(ant) = self.watched.clone() {
                        let js = self.js.clone();
                        let listed = async move {
                            let listed = orders::orders_of(&js, &ant).await.map_err(|e| format!("{e:#}"));
                            Event::Listed(ant, listed)
                        };
                        self.read = Some(listed.boxed_local());
                    }
                }
                event = maybe(&mut self.read) => {
                    if matches!(&event, Event::Read(..)) {
                        self.reading = None;
                    }
                    self.read = None;
                    return event;
                }
                event = maybe(&mut self.set) => {
                    self.set = None;
                    if let Event::Sent(ant, Sent::Applied(_)) = &event {
                        self.ask(Ask::Read(ant.clone()));
                    }
                    return event;
                }
            }
        }
    }

    /// List the orders to the ant `shown` in the pane every while, and read its settings now if `unread` and not
    /// being read; with None, of none.
    pub fn watch(&mut self, shown: Option<UserId>, unread: bool) {
        if unread
            && let Some(ant) = &shown
            && self.reading.as_ref() != Some(ant)
        {
            self.ask(Ask::Read(ant.clone()));
        }
        self.watched = shown;
    }

    pub fn ask(&mut self, ask: Ask) {
        let (js, reach) = (self.js.clone(), self.reach.clone());
        match ask {
            Ask::Read(ant) => {
                if let Some(old) = self.reading.replace(ant.clone())
                    && old != ant
                {
                    self.replaced.push(old);
                }
                let to = ant.clone();
                let read = async move {
                    let nats = reach.nats()?;
                    settings::read(&nats, &js, &to, settings::READ_WAIT).await
                };
                let read = async move {
                    Event::Read(
                        ant,
                        read.await
                            .map(|r| Reading {
                                read: r.read.map(|r| ants_tui::settings::Read {
                                    machine: r.machine,
                                    order: r.order,
                                    read_at: r.read_at,
                                    settings: r.settings,
                                }),
                                stale: r.stale,
                                orders: r.orders,
                                shared: r.shared.map(|r| {
                                    Box::new(match *r {
                                        settings::SharedRecord::Verified(r) => {
                                            ants_tui::settings::SharedRecord::Verified(r)
                                        }
                                        settings::SharedRecord::Unverified(r, why) => {
                                            ants_tui::settings::SharedRecord::Unverified(r, why)
                                        }
                                    })
                                }),
                            })
                            .map_err(|e| format!("{e:#}")),
                    )
                };
                self.read = Some(read.boxed_local());
            }
            Ask::Set(ant, machine, op) => {
                if self.set.is_some() {
                    self.queued.push_back(Ask::Set(ant, machine, op));
                    return;
                }
                let to = ant.clone();
                let sent = async move {
                    let nats = reach.nats()?;
                    if !settings::may_order(&nats) {
                        anyhow::bail!("changing settings needs a human device's admin credentials");
                    }
                    let admin = orders::Admin::of(&nats)?;
                    Ok(match admin.send(&js, Some(machine), &to, op, settings::SET_WAIT).await? {
                        orders::Sent::Applied(order, _) => Sent::Applied(order.id),
                        orders::Sent::Refused(order, o) => Sent::Refused(order.id, o.reason.unwrap_or_default()),
                        orders::Sent::Pending(order) => Sent::Pending(order.id, order.machine),
                    })
                };
                let sent = async move {
                    Event::Sent(ant, sent.await.unwrap_or_else(|e: anyhow::Error| Sent::Failed(format!("{e:#}"))))
                };
                self.set = Some(sent.boxed_local());
            }
        }
    }

    pub fn replaced(&mut self) -> Vec<UserId> {
        std::mem::take(&mut self.replaced)
    }
}

#[cfg(test)]
mod tests;
