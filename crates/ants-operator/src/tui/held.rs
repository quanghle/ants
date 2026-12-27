//! Native bus adapter for chat held.
use crate::live::maybe;
use ants_proto::UserId;
pub use ants_tui::held::Answer;
pub use ants_tui::held::Event;
pub use ants_tui::held::Item;
use async_nats::jetstream;
use futures::FutureExt as _;
use futures::future::LocalBoxFuture;
use std::path::{Path, PathBuf};
use std::time::Duration;
const GATHER_EVERY: Duration = Duration::from_secs(15);

pub struct Io {
    js: jetstream::Context,
    me: UserId,
    /// The account of the team, whose key signs the grant naming the assistant.
    account: Option<String>,
    /// The human device's credentials that sign the answers, or why there are none.
    creds: Result<PathBuf, String>,
    every: tokio::time::Interval,
    gather: Option<LocalBoxFuture<'static, Event>>,
    answer: Option<LocalBoxFuture<'static, Event>>,
}

impl Io {
    pub fn new(js: jetstream::Context, me: UserId, account: Option<String>, creds: Result<PathBuf, String>) -> Self {
        let every = tokio::time::interval(GATHER_EVERY);
        Self { js, me, account, creds, every, gather: None, answer: None }
    }

    /// The next gathering or answer done. Cancel-safe, so it can race the terminal's keys and the live feed.
    pub async fn next(&mut self) -> Event {
        loop {
            tokio::select! {
                _ = self.every.tick() => {
                    if self.gather.is_none() {
                        self.refresh();
                    }
                }
                event = maybe(&mut self.gather) => {
                    self.gather = None;
                    return event;
                }
                event = maybe(&mut self.answer) => {
                    self.answer = None;
                    self.refresh();
                    return event;
                }
            }
        }
    }

    /// Gather again now.
    pub fn refresh(&mut self) {
        let (js, me) = (self.js.clone(), self.me.clone());
        self.gather = Some(
            async move {
                Event::Read(crate::people::assistant::orders_held_for(&js, &me).await.map_err(|e| format!("{e:#}")))
            }
            .boxed_local(),
        );
    }

    /// Record `answer`, unless another one is being recorded; whether it starts.
    pub fn answer(&mut self, answer: Answer) -> bool {
        if self.answer.is_some() {
            return false;
        }
        let (js, me, account, creds) = (self.js.clone(), self.me.clone(), self.account.clone(), self.creds.clone());
        self.answer = Some(
            async move {
                let done = match creds {
                    Ok(creds) => recorded(&js, &creds, account.as_deref(), &me, &answer).await,
                    Err(e) => Err(e),
                };
                let done = done.map_err(|e| format!("{}: {e}", answer.describe()));
                Event::Done(Box::new(answer), done)
            }
            .boxed_local(),
        );
        true
    }
}

/// Record `answer` of `me`, signed with the device credentials `creds` of the team of `account`, as `ants assistant
/// confirm` does: what was done, in a line.
async fn recorded(
    js: &jetstream::Context,
    creds: &Path,
    account: Option<&str>,
    me: &UserId,
    answer: &Answer,
) -> Result<String, String> {
    use crate::people::assistant::{answer_decision, answer_order};

    let done = match &answer.held {
        Item::Order(order) => answer_order(js, creds, account, me, order, answer.answer).await,
        Item::Decision(d) => {
            answer_decision(js, creds, account, me, &d.request, std::slice::from_ref(&d.act), answer.answer).await
        }
    };
    done.map_err(|e| format!("{e:#}"))
}

#[cfg(test)]
mod tests;
