//! Native bus adapter for chat search.
use crate::live::maybe;
use crate::people::sealed::Keyring;
use crate::threads::search::{Search, SearchIo};
use crate::threads::thread::Parser;
pub use ants_tui::search::Found;
use async_nats::jetstream;
use futures::FutureExt as _;
use futures::future::LocalBoxFuture;
use std::sync::Arc;

pub struct Searches {
    js: jetstream::Context,
    /// What opens the sealed messages searched, so their text is matched and shown.
    keyring: Option<Arc<Keyring>>,
    /// What checks the claims of the messages searched that an assistant sent for its human.
    behalf: Option<Arc<crate::people::behalf::Checker>>,
    running: Option<LocalBoxFuture<'static, Found>>,
}

impl Searches {
    pub fn new(
        js: jetstream::Context,
        keyring: Option<Arc<Keyring>>,
        behalf: Option<Arc<crate::people::behalf::Checker>>,
    ) -> Self {
        Self { js, keyring, behalf, running: None }
    }

    /// Run `search`, dropping the one running.
    pub fn start(&mut self, search: Search) {
        let (js, parser) = (self.js.clone(), Parser::opening(self.keyring.clone()).checking(self.behalf.clone()));
        self.running = Some(async move { search.run(&js, parser).await }.boxed_local());
    }

    /// The matches of the search running, once found. Cancel-safe.
    pub async fn next(&mut self) -> Found {
        let found = maybe(&mut self.running).await;
        self.running = None;
        found
    }
}
