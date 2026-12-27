//! Native bus adapter for chat memories.
use crate::connection::Reach;
use crate::live::maybe;
use ants_proto::UserId;
pub use ants_tui::memories::Event;
use async_nats::jetstream;
use futures::FutureExt as _;
use futures::future::LocalBoxFuture;

pub struct Io {
    js: jetstream::Context,
    reach: Reach,
    /// The ant and asking last read.
    asked: Option<(UserId, u32)>,
    read: Option<LocalBoxFuture<'static, Event>>,
}

impl Io {
    pub fn new(nats: &crate::connection::Nats<'_>, js: jetstream::Context) -> Self {
        Self { js, reach: nats.reach(), asked: None, read: None }
    }

    /// The next read. Cancel-safe, so it can race the terminal's keys and the live feed.
    pub async fn next(&mut self) -> Event {
        let event = maybe(&mut self.read).await;
        self.read = None;
        event
    }

    /// Read the memories of the ant the view `wanted` them for, at the asking it names, unless read already.
    pub fn watch(&mut self, wanted: Option<(UserId, u32)>) {
        if wanted.is_none() || wanted == self.asked {
            return;
        }
        self.asked.clone_from(&wanted);
        let Some((ant, asked)) = wanted else { return };
        let (js, reach) = (self.js.clone(), self.reach.clone());
        self.read = Some(
            async move {
                let read = async {
                    let nats = reach.nats()?;
                    crate::admin::memories::read(&nats, &js, None, &ant).await
                };
                Event(ant.clone(), asked, read.await.map_err(|e| format!("{e:#}")))
            }
            .boxed_local(),
        );
    }
}
