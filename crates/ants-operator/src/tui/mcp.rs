//! Native bus adapter for chat mcp.
use crate::connection::Reach;
use crate::live::maybe;
use ants_proto::UserId;
pub use ants_tui::mcp::Event;
pub use ants_tui::mcp::Wanted;
use async_nats::jetstream;
use futures::FutureExt as _;
use futures::future::LocalBoxFuture;

pub struct Io {
    js: jetstream::Context,
    reach: Reach,
    /// The ant and asking last read.
    asked: Option<(UserId, u32)>,
    read: Option<LocalBoxFuture<'static, Event>>,
    /// The ant and sign-in last sent.
    signed: Option<(UserId, u32)>,
    sign: Option<LocalBoxFuture<'static, Event>>,
}

impl Io {
    pub fn new(nats: &crate::connection::Nats<'_>, js: jetstream::Context) -> Self {
        Self { js, reach: nats.reach(), asked: None, read: None, signed: None, sign: None }
    }

    /// The next read or sign-in. Cancel-safe, so it can race the terminal's keys and the live feed.
    pub async fn next(&mut self) -> Event {
        tokio::select! {
            event = maybe(&mut self.read) => {
                self.read = None;
                event
            }
            event = maybe(&mut self.sign) => {
                self.sign = None;
                event
            }
        }
    }

    /// Read the servers of the ant the view `wanted` them for at the asking it names, and send the sign-in it names,
    /// unless done already.
    pub fn watch(&mut self, wanted: Option<Wanted>) {
        let Some(Wanted { ant, asked, sign }) = wanted else { return };
        let nats = (self.js.clone(), self.reach.clone());
        if self.asked.as_ref() != Some(&(ant.clone(), asked)) {
            self.asked = Some((ant.clone(), asked));
            let (js, reach) = nats.clone();
            let ant = ant.clone();
            self.read = Some(
                async move {
                    let read = async {
                        let nats = reach.nats()?;
                        crate::admin::mcp::read(&nats, &js, None, &ant).await
                    };
                    Event::Read(ant.clone(), asked, read.await.map_err(|e| format!("{e:#}")))
                }
                .boxed_local(),
            );
        }
        let Some((sign, server, callback)) = sign else { return };
        if self.signed.as_ref() == Some(&(ant.clone(), sign)) {
            return;
        }
        self.signed = Some((ant.clone(), sign));
        let (js, reach) = nats;
        self.sign = Some(
            async move {
                let signed = async {
                    let nats = reach.nats()?;
                    crate::admin::mcp::sign_in(&nats, &js, None, &ant, &server, callback).await
                };
                Event::Signed(ant.clone(), sign, signed.await.map_err(|e| format!("{e:#}")))
            }
            .boxed_local(),
        );
    }
}
