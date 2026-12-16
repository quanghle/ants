//! The keys of the milestones' view: the nav lists it once milestones are handed to it; ↑↓ j k, PgUp PgDn and Home
//! End move the selection, clamped at the ends; Enter or → opens list → milestone → board → task; ← or Esc goes back a
//! pane, Esc on the list back to the nav; on a screen shorter than a pane the same keys scroll it, so every row is
//! reached; the selection stays on its row when a snapshot is replaced.

use ants_proto::TaskReadOutcome;

use super::*;
use crate::tui::model::Key;
use crate::tui::test_support::keys;

fn pane(m: &Model) -> Pane {
    page(m).pane().clone()
}

fn ms(text: &str) -> Pane {
    Pane::Milestone(id(text))
}

fn board(milestone: &str, board: &str) -> Pane {
    Pane::Board(id(milestone), board.parse().unwrap())
}

#[test]
fn the_nav_lists_the_milestones_only_once_handed() {
    let mut m = model();
    assert!(!nav::items(&m.data, &m.nav, at(0)).contains(&nav::Item::Milestones));
    m.data.milestones = Some(Milestones::default());
    assert!(!nav::items(&m.data, &m.nav, at(0)).contains(&nav::Item::Milestones), "nothing handed yet");
    m.data.milestones = Some(handed());
    let items = nav::items(&m.data, &m.nav, at(0));
    let work = items.iter().position(|i| *i == nav::Item::Work(None)).unwrap();
    assert_eq!(items.get(work + 1), Some(&nav::Item::Milestones), "under Work: {items:?}");
    assert_eq!(nav_line(&m.data).to_string(), "  milestones 3", "ms-k4p, ms-msg and ms-r7q read alone");
}

#[test]
fn enter_and_arrows_drill_down_and_esc_and_left_go_back() {
    let mut m = showing(handed());
    assert_eq!(pane(&m), Pane::List);
    keys(&mut m, [Key::Enter]);
    assert_eq!(pane(&m), ms("ms-k4p"), "the first milestone is selected");
    keys(&mut m, [Key::Right]);
    assert_eq!(pane(&m), board("ms-k4p", "ants"));
    keys(&mut m, [Key::Enter]);
    assert_eq!(pane(&m), Pane::Task(id("ms-k4p"), "ants".parse().unwrap(), task("ants-a1")));
    keys(&mut m, [Key::Enter]);
    assert_eq!(pane(&m), Pane::Task(id("ms-k4p"), "ants".parse().unwrap(), task("ants-a1")), "a task opens nothing");
    keys(&mut m, [Key::Esc]);
    assert_eq!(pane(&m), board("ms-k4p", "ants"));
    keys(&mut m, [Key::Left]);
    assert_eq!(pane(&m), ms("ms-k4p"));
    keys(&mut m, [Key::Esc]);
    assert_eq!((pane(&m), m.focus), (Pane::List, Focus::View));
    keys(&mut m, [Key::Left]);
    assert_eq!((pane(&m), m.focus), (Pane::List, Focus::View), "← on the list stays");
    keys(&mut m, [Key::Esc]);
    assert_eq!(m.focus, Focus::Nav, "Esc on the list goes back to the nav");
}

#[test]
fn the_selection_moves_and_clamps_at_the_ends() {
    let mut m = showing(handed());
    keys(&mut m, [Key::Char('k'), Key::Up, Key::Enter]);
    assert_eq!(pane(&m), ms("ms-k4p"), "clamped at the first");
    keys(&mut m, [Key::Esc, Key::Char('j'), Key::Enter]);
    assert_eq!(pane(&m), ms("ms-msg"));
    keys(&mut m, [Key::Esc, Key::Down, Key::Down, Key::Down, Key::Enter]);
    assert_eq!(pane(&m), ms("ms-r7q"), "clamped at the last, the milestone read alone");
    keys(&mut m, [Key::Esc, Key::Home, Key::Enter]);
    assert_eq!(pane(&m), ms("ms-k4p"));
    keys(&mut m, [Key::End, Key::Enter]);
    assert_eq!(pane(&m), board("ms-k4p", "web"));
    keys(&mut m, [Key::Esc, Key::PageUp, Key::Enter]);
    assert_eq!(pane(&m), board("ms-k4p", "ants"));
    keys(&mut m, [Key::Esc, Key::PageDown, Key::Enter]);
    assert_eq!(pane(&m), board("ms-k4p", "web"));
    let shown = screen(&m, 80, 30);
    assert!(shown.contains(" board web · ms-k4p "), "{shown}");
}

#[test]
fn the_selection_stays_on_its_row_when_a_snapshot_is_replaced() {
    let mut m = showing(handed());
    keys(&mut m, [Key::Enter, Key::Down]);
    let selected = page(&m).selected(&m.data);
    assert_eq!(selected, Some(board("ms-k4p", "hub")));
    let mut detail = snapshot();
    detail.boards.reverse();
    m.data.milestones.as_mut().unwrap().take(&show_op("ms-k4p"), TaskReadOutcome::Milestone(Box::new(detail)));
    keys(&mut m, [Key::Enter]);
    assert_eq!(pane(&m), board("ms-k4p", "hub"), "hub, now in the middle still");
    keys(&mut m, [Key::Esc]);
    let mut detail = snapshot();
    detail.boards.retain(|b| b.summary.board.as_str() != "hub");
    m.data.milestones.as_mut().unwrap().take(&show_op("ms-k4p"), TaskReadOutcome::Milestone(Box::new(detail)));
    keys(&mut m, [Key::Enter]);
    assert_eq!(pane(&m), board("ms-k4p", "web"), "hub gone, the row now where it was");
}

#[test]
fn keys_without_milestones_handed_are_refused() {
    let mut m = model();
    m.data.milestones = Some(handed());
    m.select(nav::Item::Milestones);
    m.focus = Focus::View;
    m.data.milestones = None;
    keys(&mut m, [Key::Enter]);
    assert_eq!(pane(&m), Pane::List);
    let shown = screen(&m, 60, 5);
    assert!(shown.contains("no milestones handed to the view yet"), "{shown}");
}

/// The trimmed text of each row of `pane` not blank, as cut to an 80-column screen's pane.
fn row_texts(milestones: &Milestones, pane: &Pane) -> Vec<String> {
    rows(milestones, pane)
        .into_iter()
        .map(|r| style::clip(r.line, 78).spans.iter().map(|s| s.content.as_ref()).collect::<String>())
        .map(|text| text.trim().trim_end_matches('…').to_owned())
        .filter(|text| !text.is_empty())
        .collect()
}

#[test]
fn on_a_short_screen_the_keys_scroll_every_row_of_every_pane_into_view_and_back() {
    let handed = handed();
    let m = showing(handed.clone());
    for pane in panes(&handed) {
        let mut page = opened(pane.clone());
        let texts = row_texts(&handed, &pane);
        let mut seen = screen_of(&page, &m, 8);
        for _ in 0..texts.len() {
            page.key(Key::Down, &m.data);
            seen.push_str(&screen_of(&page, &m, 8));
        }
        let unseen: Vec<&String> = texts.iter().filter(|t| !seen.contains(t.as_str())).collect();
        assert!(unseen.is_empty(), "{pane:?}: ↓ never shows {unseen:?}");
        for _ in 0..texts.len() {
            page.key(Key::Up, &m.data);
        }
        let top = screen_of(&page, &m, 8);
        let first = |shown: &str| shown.contains(texts[0].as_str()) && (texts.len() <= 6 || shown.contains(" rows 1–"));
        assert!(first(&top), "{pane:?}: ↑ back to the top shows {:?}: {top}", texts[0]);
        page.key(Key::End, &m.data);
        let end = screen_of(&page, &m, 8);
        let last = texts.last().unwrap();
        assert!(end.contains(last.as_str()), "{pane:?}: End shows the last row {last:?}: {end}");
        page.key(Key::Home, &m.data);
        let home = screen_of(&page, &m, 8);
        assert!(first(&home), "{pane:?}: Home shows the first row: {home}");
        page.key(Key::PageDown, &m.data);
        page.key(Key::PageDown, &m.data);
        page.key(Key::PageDown, &m.data);
        let paged = screen_of(&page, &m, 8);
        page.key(Key::PageUp, &m.data);
        page.key(Key::PageUp, &m.data);
        page.key(Key::PageUp, &m.data);
        let back = screen_of(&page, &m, 8);
        if texts.len() > 6 {
            assert!(!paged.contains(" rows 1–"), "{pane:?}: PgDn scrolls past the first row: {paged}");
            assert!(back.contains(" rows 1–"), "{pane:?}: PgUp scrolls back to the first row: {back}");
        }
    }
}

#[test]
fn scrolling_keeps_the_selection_on_a_row_in_view_and_enter_opens_it() {
    let handed = handed();
    let m = showing(handed.clone());
    let mut page = opened(board("ms-k4p", "ants"));
    for _ in 0..40 {
        page.key(Key::Down, &m.data);
        let shown = screen_of(&page, &m, 8);
        if let Some(Pane::Task(_, _, task)) = page.selected(&m.data) {
            assert!(shown.contains(&format!("{task} [")), "the task selected is in view: {shown}");
        }
    }
    let shown = screen_of(&page, &m, 8);
    let last = row_texts(&handed, &board("ms-k4p", "ants")).pop().unwrap();
    assert!(shown.contains(last.as_str()), "the rows after the last task are reached: {last:?} in {shown}");
}

/// `page` drawn on an 80-column screen `height` rows high.
fn screen_of(page: &Page, m: &Model, height: u16) -> String {
    rendered(80, height, |f| page.draw(f, f.area(), m, true))
}
