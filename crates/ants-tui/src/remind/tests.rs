//! Tests of reminders in the views: `b` asks when and sets the reminder with its note, and `/reminders` lists them as
//! `ants remind list` does.

use super::*;
use crate::exec::{Done, Job, Outcome};
use crate::model::Key;
use crate::test_support::live::at;
use crate::test_support::model;

#[test]
fn b_asks_when_and_sets_the_reminder_with_its_note_at_once() {
    let (thread, message) = (ThreadId::generate(), Uuid::now_v7());
    let mut m = model();
    assert_eq!(m.remind(thread.clone(), Some(message)), None);
    for c in "2h look again".chars() {
        m.key(Key::Char(c), at(0));
    }
    let line = m.prompt_line().unwrap().to_string();
    assert!(line.contains("remind of") && line.contains("2h look again"), "{line}");
    let reminder =
        Reminder { at: at(0), due: at(7200), message: Some(message), note: "look again".into(), pushed: false };
    let set = Action::Change(thread.clone(), Change::Remind(Some(reminder.clone())), 0);
    assert_eq!(m.key(Key::Enter, at(0)), Some(set));
    assert!(m.prompt.is_none());
    assert_eq!(m.data.cards.reminders.remind.get(&thread), Some(&reminder), "set at once");
    assert_eq!(m.set_reminder(thread.clone(), None), Action::Change(thread, Change::Remind(None), 0));
    assert!(m.data.cards.reminders.remind.is_empty(), "cleared at once");
}

#[test]
fn reminders_lists_them_in_the_pager_from_any_view() {
    let mut m = model();
    assert!(m.target(at(1)).is_err() && m.unfit("reminders", at(1)).is_none(), "no thread needed");
    m.follow_drafts();
    m.ui.bar.focused = true;
    m.ui.bar.set_text("/reminders");
    assert_eq!(m.key(Key::Enter, at(1)), Some(Action::Run(Job::Reminders, "/reminders".to_owned())));
    let line = "2 reminders, 1 due: the pager lists them".to_owned();
    let listed = Done { line: line.clone(), page: Some("TABLE".to_owned()), ..Done::default() };
    let outcome = Outcome { result: Ok(listed), text: "/reminders".to_owned(), quoting: None, answered: None };
    assert_eq!(m.outcome(outcome), Some(Action::Page("TABLE".to_owned())));
    assert_eq!(m.ui.bar.status.as_ref().map(|s| s.text.as_str()), Some(line.as_str()));
}
