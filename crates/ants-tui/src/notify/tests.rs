//! Tests of `/notify`: snoozing, resuming and showing the holds from any view, the channel's level, the status line,
//! and the jobs matching `ants notify`.

use std::time::Duration;

use ants_proto::{ChannelId, ChannelNotify, ThreadId};

use super::*;
use crate::exec;
use crate::model::{Action, Key, Model};
use crate::test_support::live::at;
use crate::test_support::model;

/// Send `text` from the bar of the view shown.
fn run(m: &mut Model, text: &str) -> Option<Action> {
    m.follow_drafts();
    m.ui.bar.focused = true;
    m.ui.bar.set_text(text);
    m.key(Key::Enter, at(1))
}

#[test]
fn notify_snoozes_resumes_and_shows_the_holds_from_any_view_the_level_on_a_channel() {
    let mut m = model();
    assert!(m.unfit("notify", at(1)).is_none(), "no channel needed");
    let ran = |job, text: &str| Some(Action::Run(job, text.to_owned()));
    let hour = Duration::from_hours(1);
    assert_eq!(run(&mut m, "/notify snooze 1h"), ran(exec::Job::Notify(Job::Snooze(hour)), "/notify snooze 1h"));
    assert_eq!(run(&mut m, "/notify resume"), ran(exec::Job::Notify(Job::Resume), "/notify resume"));
    assert_eq!(run(&mut m, "/notify status"), ran(exec::Job::Notify(Job::Status), "/notify status"));
    assert_eq!(run(&mut m, "/notify mentions"), None);
    let status = m.ui.bar.status.as_ref().map(|s| s.text.as_str());
    assert_eq!(status, Some("/notify sets a channel's notify level: show the channel first"));
}

#[test]
fn the_status_line_counts_what_the_pager_lists() {
    let mut prefs = NotifyPrefs::default();
    assert_eq!(shown(&prefs), Done { line: "not snoozed".to_owned(), ..Done::default() });
    prefs.snoozed_until = Some(at(3600));
    let snoozed = shown(&prefs);
    assert!(snoozed.line.starts_with("snoozed until ") && snoozed.page.is_none(), "{snoozed:?}");
    let (deploy, ops) = (ThreadId::generate(), "ops".parse::<ChannelId>().unwrap());
    prefs.muted.insert(deploy.clone(), at(7200));
    prefs.set_channel(&ops, ChannelNotify::Mentions);
    let held = shown(&prefs);
    assert_eq!(held.line, format!("{}, 1 muted thread, 1 channel's notify level: the pager lists them", snoozed.line));
    let page = held.page.unwrap();
    let lines: Vec<&str> = page.lines().collect();
    assert_eq!(lines[0], snoozed.line);
    assert!(lines[1].starts_with(&format!("muted thread {deploy} until ")), "{page}");
    assert_eq!(lines[2..], ["#ops notifies mentions (@mentions only)"]);
    prefs.snoozed_until = None;
    prefs.muted.insert(ThreadId::generate(), at(7200));
    prefs.set_channel(&ops, ChannelNotify::Humans);
    assert_eq!(shown(&prefs).line, "not snoozed, 2 muted threads: the pager lists them");
}
