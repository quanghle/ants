//! Integration tests of shared chat components with the operator model.

use super::model::{Action, Key, Level, Overlay, Prompt};
use super::test_support::{model, screen};
use super::{notices, react};
use crate::test_support::live::at;

#[test]
fn n_lists_the_notices_of_the_run_latest_first_each_in_full_with_its_time() {
    let mut m = model();
    let long = "the daemon refused the order: ".to_owned() + &"far too long a reason ".repeat(8);
    m.notify(long.trim_end(), Level::Error, at(1));
    m.key(Key::Down, at(2));
    m.notify("tool calls: none", Level::Info, at(3));
    assert_eq!(m.key(Key::Char('N'), at(4)), None);
    let shown = screen(&m, 80, 24, at(9));
    let (latest, earlier) = (shown.find("tool calls: none").unwrap(), shown.find("✗ the daemon").unwrap());
    assert!(latest < earlier, "the latest first: {shown}");
    let time = |t| at(t).with_timezone(&chrono::Local).format("%H:%M:%S").to_string();
    assert!(shown.contains(&format!("{}  tool calls: none", time(3))), "{shown}");
    assert!(shown.contains(&time(1)), "{shown}");
    assert!(shown.contains("far too long a reason far too long a reason"), "in full: {shown}");
    assert!(shown.contains("           reason "), "none of it cut: {shown}");
    assert!(shown.contains(notices::CLOSE), "{shown}");
    assert_eq!(m.key(Key::Char('x'), at(5)), None, "other keys do nothing");
    assert!(m.overlays.iter().any(|o| matches!(o, Overlay::Log(_))));
    assert_eq!(m.key(Key::Char('q'), at(5)), None, "q closes the notices");
    assert!(m.overlays.is_empty());
    assert_eq!(m.key(Key::Char('q'), at(5)), None, "and does not quit right after");
    m.key(Key::Char('N'), at(9));
    assert_eq!(m.key(Key::Interrupt, at(9)), None);
    assert!(m.overlays.is_empty(), "Ctrl-C closes them too");
    assert_eq!(m.key(Key::Char('q'), at(9)), Some(Action::Quit));
}

#[test]
fn a_paste_while_the_notices_show_is_dropped() {
    let mut m = model();
    m.notify("tool calls: none", Level::Info, at(1));
    m.key(Key::Char('N'), at(2));
    m.paste("hello", at(2));
    assert_eq!((m.ui.bar.text(), m.ui.bar.focused), (String::new(), false), "the bar takes none of it");
    assert!(!m.overlays.is_empty(), "the notices still show");
}

#[test]
fn only_the_latest_notices_are_kept() {
    let mut m = model();
    for i in 0..=notices::KEPT {
        m.notify(format!("notice {i}"), Level::Info, at(1));
    }
    assert_eq!(m.ui.notices.len(), notices::KEPT);
    assert_eq!(m.ui.notices[0].text, "notice 1");
}

#[test]
fn the_picker_edits_what_is_typed_as_the_bar_does() {
    use super::input::{Typed, exercise};
    let mut m = model();
    m.prompt = Some(Prompt::React(react::Picker::new(ants_proto::Uuid::now_v7())));
    let now = at(0);
    let want = exercise(|typed| match typed {
        Typed::Key(key) => _ = m.key(key, now),
        Typed::Paste(text) => m.paste(text, now),
    });
    let Some(Prompt::React(picker)) = &m.prompt else { panic!("the picker") };
    assert_eq!(picker.typed_text(), want);
    assert!(picker.line().to_string().starts_with(" react X▏a b hi "), "{}", picker.line());
}
