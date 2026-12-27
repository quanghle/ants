//! Native chat images adapter.
use crate::messages::attachments;
use crate::people::sealed::Keyring;
use ants_client::attachments::Listed;
use ants_proto::AttachmentHandle;
pub use ants_tui::images::encode;
pub use ants_tui::images::picker;
pub use ants_tui::images::wanted;
use anyhow::Result;
use async_nats::jetstream;
use futures::future::{FutureExt as _, LocalBoxFuture};
use futures::stream::{FuturesUnordered, StreamExt as _};
use ratatui_image::picker::Picker;
use ratatui_image::protocol::Protocol;
use std::collections::HashSet;
use std::sync::Arc;
type Encoded = (AttachmentHandle, Option<Protocol>);

pub struct Io {
    picker: Picker,
    js: jetstream::Context,
    keyring: Option<Arc<Keyring>>,
    asked: HashSet<AttachmentHandle>,
    jobs: FuturesUnordered<LocalBoxFuture<'static, Encoded>>,
}

impl Io {
    pub fn new(picker: Picker, js: jetstream::Context, keyring: Option<Arc<Keyring>>) -> Self {
        Self { picker, js, keyring, asked: HashSet::new(), jobs: FuturesUnordered::new() }
    }

    /// Fetch and encode those of `wanted` not asked for yet, forgetting the rest; whether any are new.
    pub fn want(&mut self, wanted: &[Listed]) -> bool {
        self.asked.retain(|handle| wanted.iter().any(|l| &l.handle == handle));
        let mut new = false;
        for listed in wanted {
            if self.asked.insert(listed.handle.clone()) {
                new = true;
                let (js, picker, listed) = (self.js.clone(), self.picker.clone(), listed.clone());
                let keyring = self.keyring.clone();
                self.jobs.push(
                    async move {
                        let image = encoded(&js, keyring.as_deref(), picker, &listed)
                            .await
                            .inspect_err(|e| tracing::debug!(handle = %listed.handle, "showing an image: {e:#}"))
                            .ok();
                        (listed.handle, image)
                    }
                    .boxed_local(),
                );
            }
        }
        new
    }

    /// Ask for every image again, as after the terminal was handed over and may have dropped those it had.
    pub fn reset(&mut self) {
        self.asked.clear();
    }

    /// The next image encoded that is still wanted; pending while none is being encoded.
    pub async fn next(&mut self) -> Encoded {
        loop {
            match self.jobs.next().await {
                Some((handle, image)) if self.asked.contains(&handle) => return (handle, image),
                Some(_) => {}
                None => std::future::pending().await,
            }
        }
    }
}

/// The image attachment `listed`, fetched, checked, opened with `keyring` when sealed, and encoded with `picker`.
async fn encoded(
    js: &jetstream::Context,
    keyring: Option<&Keyring>,
    picker: Picker,
    listed: &Listed,
) -> Result<Protocol> {
    let (_, bytes) = attachments::open(js, keyring, &listed.handle, Some(&listed.attachment), listed.stored).await?;
    tokio::task::spawn_blocking(move || encode(&picker, &bytes)).await?
}

#[cfg(test)]
mod tests;
