//! Observe human reactions to ant replies with the keeper's read rights; only counts leave the listener.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, Weak};

use ants_daemon::monitoring::metrics::{self, Exposition, Kind, Source};
use ants_daemon::records::direct_kv::DirectKv;
use ants_daemon::records::reactions;
use ants_daemon::sync::MutexExt as _;
use ants_proto::{HUMANS_BUCKET, HumanEntry, JsDomain, ReactionEntry, UserId};
use anyhow::Result;
use async_nats::jetstream;
use futures::StreamExt as _;

use crate::signing::signer::AbortOnDrop;

#[derive(Default)]
pub(super) struct Feedback {
    watching: Mutex<Weak<async_nats::Client>>,
    totals: Mutex<BTreeMap<UserId, [u64; 2]>>,
}

impl Feedback {
    /// Watch the reactions added over `js` for as long as the returned guard lives, watching again every `retry`
    /// after a failure.
    pub(super) fn start(
        self: &Arc<Self>,
        js: jetstream::Context,
        domain: Option<JsDomain>,
        retry: std::time::Duration,
    ) -> AbortOnDrop {
        let source = self.clone();
        AbortOnDrop(tokio::spawn(async move {
            loop {
                if let Err(e) = source.watch(&js, domain.as_ref()).await {
                    tracing::warn!("watching human reply feedback, again in {retry:?}: {e:#}");
                }
                tokio::time::sleep(retry).await;
            }
        }))
    }

    async fn watch(&self, js: &jetstream::Context, domain: Option<&JsDomain>) -> Result<()> {
        let humans = DirectKv::new(js, domain, HUMANS_BUCKET).await?;
        let additions = reactions::watch_additions(js).await?;
        let connected = Arc::new(js.client());
        *self.watching.locked() = Arc::downgrade(&connected);
        tokio::pin!(additions);
        while let Some(entry) = additions.next().await {
            if let Err(e) = self.count(js, &humans, entry).await {
                tracing::debug!("skipping a reply reaction: {e:#}");
            }
        }
        drop(connected);
        Ok(())
    }

    async fn count(&self, js: &jetstream::Context, humans: &DirectKv, entry: ReactionEntry) -> Result<()> {
        let index = match entry.reaction.as_str() {
            "thumbsup" | "thumbs-up" => 0,
            "thumbsdown" | "thumbs-down" => 1,
            _ => return Ok(()),
        };
        if entry.on_behalf_of.is_none()
            && is_human(humans, &entry.by).await?
            && let Some(ant) = reactions::reply_author(js, entry.message).await?
            && !is_human(humans, &ant).await?
        {
            self.totals.locked().entry(ant).or_default()[index] += 1;
        }
        Ok(())
    }
}

async fn is_human(humans: &DirectKv, user: &UserId) -> Result<bool> {
    Ok(humans.get(user.as_str()).await?.is_some_and(|value| {
        serde_json::from_slice::<HumanEntry>(&value).is_ok_and(|entry| entry.check_key(user.as_str()).is_ok())
    }))
}

impl Source for Feedback {
    fn healthy(&self) -> bool {
        self.watching.locked().upgrade().is_some_and(|client| metrics::connected(&client))
    }

    fn unhealthy(&self) -> String {
        "no live reaction watch".to_owned()
    }

    fn render(&self, out: &mut Exposition) {
        let name = "ants_human_reply_reactions_total";
        out.family(name, Kind::Counter, "Human thumbs-up or thumbs-down reactions added to stored ant replies.");
        for (ant, counts) in self.totals.locked().iter() {
            for (reaction, n) in ["thumbs-up", "thumbs-down"].into_iter().zip(counts) {
                out.sample(name, &[("ant", ant.as_str()), ("reaction", reaction)], *n as f64);
            }
        }
    }
}
