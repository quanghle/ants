//! Observe the checker's task log watch without changing its credentials.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::Duration;

use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata, Subscriber};

/// Readiness and delivery of a watch on one task. Scope the subscriber to a current-thread test.
#[derive(Clone)]
pub struct TaskWatch {
    key: String,
    ready: Arc<AtomicBool>,
    received: Arc<AtomicBool>,
}

impl TaskWatch {
    pub fn new(task: &ants_proto::TaskId) -> Self {
        Self { key: task.key(), ready: Arc::default(), received: Arc::default() }
    }

    pub fn capture(&self) -> tracing::subscriber::DefaultGuard {
        tracing::subscriber::set_default(self.clone())
    }

    /// The checker has subscribed and reread this task as still open.
    pub async fn ready(&self) {
        crate::eventually_within(Duration::from_secs(10), "checker to watch the open task", async || {
            self.ready.load(Relaxed)
        })
        .await;
    }

    /// The checker received a change to this task from that watch.
    pub async fn received(&self) {
        crate::eventually_within(Duration::from_secs(10), "checker to receive the task log change", async || {
            self.received.load(Relaxed)
        })
        .await;
    }
}

impl Subscriber for TaskWatch {
    fn enabled(&self, meta: &Metadata<'_>) -> bool {
        meta.target() == "ants::task_log_watch"
    }

    fn event(&self, event: &Event<'_>) {
        struct Fields<'a> {
            key: &'a str,
            matches: bool,
            ready: Option<bool>,
        }

        impl Visit for Fields<'_> {
            fn record_str(&mut self, field: &Field, value: &str) {
                if field.name() == "key" {
                    self.matches = value == self.key;
                }
            }

            fn record_bool(&mut self, field: &Field, value: bool) {
                if field.name() == "ready" {
                    self.ready = Some(value);
                }
            }

            fn record_debug(&mut self, _: &Field, _: &dyn std::fmt::Debug) {}
        }

        let mut fields = Fields { key: &self.key, matches: false, ready: None };
        event.record(&mut fields);
        if fields.matches {
            match fields.ready {
                Some(true) => self.ready.store(true, Relaxed),
                Some(false) => self.received.store(true, Relaxed),
                None => {}
            }
        }
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}
