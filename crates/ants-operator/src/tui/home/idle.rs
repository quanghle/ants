//! The idle chat's home refresh and frame, with a manual CPU probe on the same data.

use std::time::{Duration, Instant};
#[cfg(unix)]
use std::{io, process::Command};

use ants_proto::{Reminder, ThreadId, Verdict};
#[cfg(unix)]
use chrono::{DateTime, Utc};

#[cfg(unix)]
use super::Snapshot;
use super::{Queue, Why, items, waiting_count};
use crate::live::Event;
#[cfg(unix)]
use crate::test_support::live::message;
use crate::test_support::live::{at, request};
use crate::tools::{State, Update};
use crate::tui::{frame, terminal, test_support};

#[test]
fn idle_ticks_share_the_snapshot_and_a_new_item_announces_at_once() {
    let mut model = test_support::model();
    let mut queue = Queue::default();
    let mut attention = terminal::Attention::new(ants_daemon::config::Notify::Bell);
    attention.focus(false);
    let mut output = Vec::new();
    let start = Instant::now();
    assert!(queue.refresh(&model.data, at(0), false, start));
    attention.update(queue.waiting(), &mut output).unwrap();
    let initial = queue.items.clone();
    for i in 1..20 {
        assert!(!queue.refresh(&model.data, at(0), false, start + Duration::from_millis(i * 50)));
        assert!(std::rc::Rc::ptr_eq(&initial, &queue.items));
    }
    let request = request("dev-a", "new", vec![Verdict::AllowOnce]);
    model.take(Event::Approval(Update::Pending(request)), at(0));
    assert!(queue.refresh(&model.data, at(0), true, start + Duration::from_millis(950)));
    attention.update(queue.waiting(), &mut output).unwrap();
    assert_eq!(output.iter().filter(|&&b| b == 7).count(), 1);
    assert!(String::from_utf8_lossy(&output).contains("ants (1)"));
    assert!(!queue.refresh(&model.data, at(0), false, start + Duration::from_millis(999)));
    assert!(queue.refresh(&model.data, at(0), false, start + Duration::from_millis(1950)));
    attention.update(queue.waiting(), &mut output).unwrap();
    assert_eq!(output.iter().filter(|&&b| b == 7).count(), 1, "the same request never rings twice");
}

#[test]
fn a_time_dependent_item_announces_within_a_second_without_new_data() {
    let mut model = test_support::model();
    let thread = ThreadId::generate();
    model
        .data
        .cards
        .reminders
        .remind(&thread, Reminder { at: at(0), due: at(1), message: None, note: "due".into(), pushed: false });
    let mut queue = Queue::default();
    let mut attention = terminal::Attention::new(ants_daemon::config::Notify::Bell);
    attention.focus(false);
    let mut output = Vec::new();
    let start = Instant::now();
    assert!(queue.refresh(&model.data, at(0), false, start));
    attention.update(queue.waiting(), &mut output).unwrap();
    for i in 1..20u64 {
        let now = at(0) + chrono::TimeDelta::milliseconds(i.cast_signed() * 50);
        assert!(!queue.refresh(&model.data, now, false, start + Duration::from_millis(i * 50)));
    }
    assert!(queue.refresh(&model.data, at(1), false, start + Duration::from_secs(1)));
    attention.update(queue.waiting(), &mut output).unwrap();
    assert_eq!(queue.items.iter().map(|i| (i.why, &i.thread)).collect::<Vec<_>>(), [(Why::Reminder, &thread)]);
    assert_eq!(output.iter().filter(|&&b| b == 7).count(), 1);
    assert!(String::from_utf8_lossy(&output).contains("ants (1)"));
}

#[test]
fn a_frame_reuses_the_snapshot_for_home_nav_compact_and_catchup_and_never_keeps_it_after() {
    let mut model = test_support::model();
    let mut request = request("dev-a", "pending", vec![Verdict::AllowOnce]);
    request.requested_at = at(0);
    model.take(Event::Approval(Update::Pending(request.clone())), at(0));
    let mut queue = Queue::default();
    queue.refresh(&model.data, at(0), false, Instant::now());
    model.take(Event::Approval(Update::Resolved(request, State::Expired)), at(1));
    let frame = |model: &crate::tui::model::Model| {
        crate::test_support::render::rendered(140, 40, |f| frame::draw_home(f, model, at(1), &queue.items))
    };
    let shown = frame(&model);
    assert!(shown.contains("Home 1"), "{shown}");
    assert!(shown.contains("Home (1)"), "{shown}");
    assert!(shown.contains("1 waiting"), "{shown}");
    assert_eq!(waiting_count(&model.data, at(1)), 0);
    assert_eq!(items(&model.data, at(1)).len(), 1);
    assert!(items(&model.data, at(1))[0].settled());
    model.compact = true;
    let shown = frame(&model);
    assert!(shown.contains("1 approve"), "{shown}");
    let shown = test_support::screen(&model, 140, 2, at(1));
    assert!(shown.contains("nothing waits"), "{shown}");
}

#[cfg(unix)]
fn cycle(model: &crate::tui::model::Model, queue: &mut Queue, attention: &mut terminal::Attention, now: DateTime<Utc>) {
    if queue.refresh(&model.data, now, false, Instant::now()) {
        attention.update(queue.waiting(), &mut io::sink()).unwrap();
    }
}

#[cfg(unix)]
fn draw(model: &crate::tui::model::Model, snapshot: &Snapshot, now: DateTime<Utc>) {
    crate::test_support::render::rendered(140, 40, |f| frame::draw_home(f, model, now, snapshot));
}

#[cfg(unix)]
fn workload() -> crate::tui::model::Model {
    let mut model = test_support::model();
    for i in 0..500 {
        let thread = ThreadId::generate();
        let mut first = message(i * 2 + 1, &thread, "alice", "dev-a", "work");
        first.owner = Some(crate::test_support::live::user("alice"));
        let mut entries = vec![first];
        if i % 5 == 0 {
            entries.push(message(i * 2 + 2, &thread, "dev-a", "alice", "done"));
        }
        model.stored(entries, at(1000));
    }
    for i in 0..5 {
        model.data.live.approvals.push(request("dev-a", &format!("tool {i}"), vec![Verdict::AllowOnce]));
    }
    model
}

#[test]
#[cfg(unix)]
#[ignore = "manual idle CPU probe: cargo test -p ants-operator --lib tui::home::idle::idle_cpu -- --ignored --nocapture"]
fn idle_cpu() {
    let model = workload();
    let mut queue = Queue::default();
    let mut attention = terminal::Attention::new(ants_daemon::config::Notify::Off);
    let start = Instant::now();
    let mut ticks = 0;
    let mut frames = 0;
    let mut next = start;
    let mut drawn = start;
    let cpu = cpu_time();
    while start.elapsed() < Duration::from_secs(10) {
        let tick_at = Instant::now();
        if tick_at < next {
            std::thread::sleep(next - tick_at);
            continue;
        }
        cycle(&model, &mut queue, &mut attention, at(1000));
        if drawn.elapsed() >= Duration::from_secs(1) {
            draw(&model, &queue.items, at(1000));
            drawn = Instant::now();
            frames += 1;
        }
        ticks += 1;
        next += Duration::from_millis(50);
    }
    let cpu = cpu_time().saturating_sub(cpu);
    eprintln!(
        "idle chat home: {:.2}% of a core; {ticks} ticks, {frames} frames, {} items (10 s, 500 threads)",
        cpu.as_secs_f64() / start.elapsed().as_secs_f64() * 100.0,
        queue.items.len(),
    );
}

#[cfg(unix)]
fn cpu_time() -> Duration {
    let output = Command::new("ps").args(["-p", &std::process::id().to_string(), "-o", "time="]).output().unwrap();
    assert!(output.status.success(), "{output:?}");
    let text = String::from_utf8(output.stdout).unwrap();
    let mut parts = text.trim().rsplit(':');
    let mut seconds = parts.next().unwrap().split('.');
    let secs = seconds.next().unwrap().parse::<u64>().unwrap();
    let fraction = seconds.next().unwrap_or("0");
    let fraction = if fraction.len() >= 2 { &fraction[..2] } else { fraction };
    let hundredths = fraction.parse::<u64>().unwrap() * if fraction.len() == 1 { 10 } else { 1 };
    let minutes = parts.next().unwrap().parse::<u64>().unwrap();
    let hours = parts.next().map_or(0, |v| v.parse::<u64>().unwrap());
    Duration::from_millis(((hours * 60 + minutes) * 60 + secs) * 1000 + hundredths * 10)
}
