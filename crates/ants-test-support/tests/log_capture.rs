//! A test's scoped log capture sees its own events even when another thread, with no subscriber, first reaches the
//! same callsite while or before the capture is registered (tokio-rs/tracing#3611).
//!
//! Alone in its test binary, so no other test's subscriber hides the race.

use std::sync::{Arc, Mutex};

use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata, Subscriber};

#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<String>>>);

impl Subscriber for Captured {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }

    fn event(&self, event: &Event<'_>) {
        struct Message(String);
        impl Visit for Message {
            fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
                if field.name() == "message" {
                    self.0 = format!("{value:?}");
                }
            }
        }
        let mut message = Message(String::new());
        event.record(&mut message);
        self.0.lock().unwrap().push(message.0);
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}

fn warn(what: &str) {
    tracing::warn!("{what}");
}

fn warn_before_capture(what: &str) {
    tracing::warn!("{what}");
}

#[test]
fn a_capture_sees_its_event_after_a_thread_without_a_subscriber_reached_the_callsite_first() {
    let captured = Captured::default();
    let guard = ants_test_support::capture_logs(captured.clone());
    std::thread::spawn(|| warn("elsewhere")).join().unwrap();
    warn("here");
    assert_eq!(*captured.0.lock().unwrap(), ["here"]);
    drop(guard);

    std::thread::spawn(|| warn_before_capture("before capture")).join().unwrap();
    let captured = Captured::default();
    let _guard = ants_test_support::capture_logs(captured.clone());
    warn_before_capture("after capture");
    assert_eq!(*captured.0.lock().unwrap(), ["after capture"]);
}
