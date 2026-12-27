//! Strings of a snapshot made terminal-safe: control characters, escape sequences, line breaks and characters
//! reordering text left out of every row, and a title too long for the pane cut to its width with `…`.

use super::*;

const HOSTILE: &str = "Evil\u{1b}[2J\u{1b}]8;;https://x\u{7}title\u{202e}desrever\u{2066}\r\nsecond line\u{0}";

fn hostile() -> Milestones {
    let mut list = list();
    list.milestones[0].milestone.name = HOSTILE.to_owned();
    list.board_focuses[0].active_focus_name = Some(HOSTILE.to_owned());
    let mut detail = snapshot();
    detail.milestone.summary.name = HOSTILE.to_owned();
    let board = &mut detail.boards[0];
    board.summary.release_version = Some(HOSTILE.to_owned());
    board.tasks[0].title = HOSTILE.to_owned();
    board.tasks[0].pending_reviews[0].title = HOSTILE.to_owned();
    board.tasks[0].unlanded_result_pr = Some(HOSTILE.to_owned());
    board.tasks[1].title = "x".repeat(500);
    let web = &mut detail.boards[2];
    web.removal_records[0].reason = HOSTILE.to_owned();
    let mut m = Milestones::default();
    m.take(&list_op(), TaskReadOutcome::Milestones(Box::new(list)));
    m.take(&show_op("ms-k4p"), TaskReadOutcome::Milestone(Box::new(detail)));
    m
}

fn unsafe_char(c: char) -> bool {
    c.is_control()
        || matches!(c, '\u{61c}' | '\u{200e}' | '\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
}

#[test]
fn no_row_carries_a_control_or_reordering_character() {
    let m = hostile();
    let mut seen = 0;
    for pane in panes(&m) {
        for row in rows(&m, &pane) {
            let line: String = row.line.spans.iter().map(|s| s.content.as_ref()).collect();
            assert!(!line.chars().any(unsafe_char), "{pane:?}: {line:?}");
            seen += usize::from(line.contains("Evil[2J]8;;https://xtitledesrever second line"));
        }
    }
    assert!(seen >= 6, "the hostile strings are shown, made safe: {seen}");
}

#[test]
fn an_over_long_title_is_cut_to_the_width_with_an_ellipsis() {
    let m = showing(hostile());
    let page = opened(Pane::Board(id("ms-k4p"), "ants".parse().unwrap()));
    let shown = rendered(80, 40, |f| page.draw(f, f.area(), &m, true));
    let line = shown.lines().find(|l| l.contains("ants-a2")).expect("the task row");
    assert!(line.contains("xxxx…│"), "{line}");
    assert!(!shown.lines().any(|l| l.chars().any(unsafe_char)), "{shown}");
}
