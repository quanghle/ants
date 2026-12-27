//! Native bus adapter for chat catchup.
use crate::ants::colony;
use crate::messages::send;
use crate::people::humans;
use crate::threads::summary;
use crate::threads::thread_meta::Meta;
use ants_daemon::bus;
use ants_daemon::config::{Summaries, SummaryConfig};
use ants_proto::{JsDomain, SummaryRequest};
pub use ants_tui::catchup::Ask;
pub use ants_tui::catchup::ChatState;
pub use ants_tui::catchup::Got;
pub use ants_tui::catchup::Summarised;
pub use ants_tui::catchup::keep;
pub use ants_tui::catchup::load;
pub use ants_tui::catchup::scoped;
pub use ants_tui::catchup::state_path;
use anyhow::{Result, anyhow};
use async_nats::jetstream;
use chrono::Utc;
use futures::future::LocalBoxFuture;
use futures::stream::FuturesUnordered;
use futures::{FutureExt as _, StreamExt as _};
use std::rc::Rc;
use std::time::Duration;
const WAIT: Duration = Duration::from_secs(600);

struct Ctx {
    client: async_nats::Client,
    js: jetstream::Context,
    me: humans::Me,
    domain: Option<JsDomain>,
    config: Result<SummaryConfig, String>,
    meta: Option<Meta>,
}

/// The summary requests running.
pub struct Io {
    ctx: Rc<Ctx>,
    jobs: FuturesUnordered<LocalBoxFuture<'static, Summarised>>,
}

impl Io {
    pub async fn open(nats: &crate::connection::Nats<'_>, client: async_nats::Client, js: jetstream::Context) -> Self {
        let config = crate::defaults::summaries().map_err(|e| format!("{e:#}"));
        let meta = crate::threads::thread_meta::open(nats, &js)
            .await
            .inspect_err(|e| tracing::debug!("not keeping TL;DRs: {e:#}"))
            .ok();
        let ctx = Ctx { client, js, me: nats.me.clone(), domain: nats.domain.cloned(), config, meta };
        Self { ctx: Rc::new(ctx), jobs: FuturesUnordered::new() }
    }

    /// Whether TL;DRs are asked for ahead of time.
    pub fn ahead(&self) -> bool {
        self.ctx.config.as_ref().is_ok_and(|c| c.mode == Summaries::Ahead)
    }

    pub fn ask(&mut self, ask: Ask) {
        let ctx = Rc::clone(&self.ctx);
        self.jobs.push(
            async move {
                let mut warnings = Vec::new();
                let result = ctx.run(&ask, &mut warnings).await;
                Summarised { ask, result, warnings }
            }
            .boxed_local(),
        );
    }

    /// The next request to end; pending while none runs.
    pub async fn next(&mut self) -> Summarised {
        match self.jobs.next().await {
            Some(summarised) => summarised,
            None => std::future::pending().await,
        }
    }
}

impl Ctx {
    async fn run(&self, ask: &Ask, warnings: &mut Vec<String>) -> Result<Got> {
        let config = self.config.as_ref().map_err(|e| anyhow!("{e}"))?;
        match ask {
            Ask::Tldr { thread, ahead } => {
                if *ahead {
                    let spent = summary::spent_today(&self.js, &self.me.id, Utc::now()).await?;
                    if spent >= config.daily_tokens {
                        return Ok(Got::Spent(spent));
                    }
                }
                let Some((text, request)) = summary::tldr_request(&self.js, thread).await? else {
                    return Ok(Got::Empty);
                };
                let reply = self.ask(config, text, request.clone(), warnings).await?;
                let tldr = summary::tldr_of(&request, &reply, &self.me.id)
                    .ok_or_else(|| anyhow!("a TL;DR request with no thread"))?;
                if let Some(meta) = &self.meta
                    && let Err(e) = meta.put_summary(&tldr).await
                {
                    warnings.push(format!("not keeping the TL;DR: {e:#}"));
                }
                Ok(Got::Tldr(tldr))
            }
            Ask::Digest(since) => {
                let Some((text, request)) = summary::digest_request(&self.js, *since).await? else {
                    return Ok(Got::Empty);
                };
                let reply = self.ask(config, text, request, warnings).await?;
                let tokens = reply.summary.as_ref().and_then(|s| s.tokens).unwrap_or_default();
                Ok(Got::Digest { by: reply.from, text: reply.text.trim().to_owned(), tokens })
            }
        }
    }

    /// Ask `config`'s ant for `request` as `ants thread tldr` and `ants digest` do, and wait for its reply, marked
    /// read.
    async fn ask(
        &self,
        config: &SummaryConfig,
        text: String,
        request: SummaryRequest,
        warnings: &mut Vec<String>,
    ) -> Result<ants_proto::Envelope> {
        let envelope = summary::request_envelope(&self.me.id, config.ant.clone(), text, request);
        // Subscribe first so a fast reply is not missed.
        let mut replies = bus::caught_up_inbox(&self.client, &self.js, &self.me.id, self.me.reading()).await?;
        warnings.extend(colony::unserved_warnings(&self.js, &[&envelope.to]).await);
        if send::deliver(&self.js, self.domain.as_ref(), &envelope).await? == bus::Stored::Outbox {
            warnings.push(send::OUTBOX.to_owned());
        }
        let wait = summary::reply(&mut replies, &envelope);
        let reply = tokio::time::timeout(WAIT, wait)
            .await
            .map_err(|_| anyhow!("{} gave no summary within {}m", envelope.to, WAIT.as_secs() / 60))??;
        summary::taken(&self.js, &self.me.id, reply).await
    }
}
