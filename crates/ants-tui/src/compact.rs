//! The two-line pane of `ants chat --compact` and bare `ants --compact`, as for a tmux split: what waits on the human
//! by kind, the ants working and on what, and the ants' spend that UTC day; then the top home item with its keys, which
//! act on it as in home.

use chrono::{DateTime, Utc};
use ratatui::Frame;
use ratatui::layout::{Constraint, Layout};
use ratatui::style::Style;
use ratatui::text::{Line, Span};
use ratatui::widgets::Paragraph;

use super::home::{self, Shown as _, Why};
use super::model::{Action, Data, Focus, Key, Level, Model, Page};
use super::nav;
use super::style;
use super::work::dollars;
use crate::Link;
use crate::text::ago;

/// The keys of the pane, after the top item.
const KEYS: &str = "Enter open in the full view · q quit";

/// How many home items there are of each kind, in home's order, the kinds with none left out.
pub fn counts(items: &[home::Item]) -> Vec<(Why, usize)> {
    let mut counts: Vec<(Why, usize)> = Vec::new();
    for item in items {
        match counts.last_mut() {
            Some((why, n)) if *why == item.why => *n += 1,
            _ => counts.push((item.why, 1)),
        }
    }
    counts
}

/// The ants working, each with what it does: as their progress says, else as the colony does.
fn working(data: &Data) -> Vec<String> {
    let mut shown: Vec<String> = data
        .live
        .order
        .iter()
        .filter_map(|thread| data.live.progress_of(thread, usize::MAX))
        .flat_map(|(line, _)| line.split(" | ").map(str::to_owned).collect::<Vec<_>>())
        .collect();
    for entry in &data.live.colony {
        let ant = format!("{}:", entry.ant);
        if entry.activity == ants_proto::Activity::Working && !shown.iter().any(|s| s.starts_with(&ant)) {
            shown.push(entry.ant.to_string());
        }
    }
    shown
}

pub fn draw(frame: &mut Frame, model: &Model, now: DateTime<Utc>) {
    let [first, second] = Layout::vertical([Constraint::Length(1), Constraint::Length(1)]).areas(frame.area());
    let data = &model.data;
    let items = home::waiting(data, now);
    let bar = || Span::styled(" │ ", style::dim());
    let mut spans = vec![Span::styled("ants ▸ ", Style::new().bold())];
    let counts = counts(&items);
    if counts.is_empty() {
        let what = if home::loading(data) {
            "Home is loading"
        } else if home::waiting_unavailable(data) {
            "Home ?"
        } else {
            "nothing waits"
        };
        spans.push(Span::styled(what, style::dim()));
    }
    for (i, (why, n)) in counts.into_iter().enumerate() {
        if i > 0 {
            spans.push(Span::styled(" · ", style::dim()));
        }
        spans.push(Span::styled(format!("{n} {}", why.label()), Style::new().fg(why.color())));
    }
    spans.push(bar());
    let working = working(data);
    if working.is_empty() {
        spans.push(Span::styled("no ant working", style::dim()));
    } else {
        let working: Vec<String> = working.iter().map(|w| format!("◐ {w}")).collect();
        spans.push(Span::raw(working.join(" · ")));
    }
    spans.push(bar());
    let today = data.cards.today().map_or_else(|| "$?".to_owned(), |s| dollars(s.cost));
    spans.push(Span::raw(format!("{today} today")));
    let down = match data.live.link {
        Link::Connected => None,
        Link::Down(since) => Some(("disconnected", since)),
        Link::Unreached(since) => Some(("hub out of reach", since)),
    };
    if let Some((what, since)) = down {
        spans.push(bar());
        spans.push(Span::styled(format!("○ {what} {}", ago(since, now)), Style::new().fg(style::ERROR)));
    }
    frame.render_widget(Paragraph::new(Line::from(spans)), first);
    frame.render_widget(Paragraph::new(second_line(model, &items, now, second.width)), second);
}

/// The latest notice, else the top home item with the keys.
fn second_line(model: &Model, items: &[home::Item], now: DateTime<Utc>, width: u16) -> Line<'static> {
    if model.quitting_at(now) {
        return Line::styled(format!("      {}", super::frame::QUIT_AGAIN), Style::new().fg(style::INFO));
    }
    if let Some(line) = model.prompt_line() {
        return line;
    }
    if let Some(notice) = model.notice_at(now) {
        let mut line = style::notice(&notice.text, notice.level == Level::Error, width.saturating_sub(5));
        line.spans.insert(0, Span::raw("     "));
        return line;
    }
    if let Some(line) = model.asking().and_then(super::approvals::Asking::status) {
        return line;
    }
    let Some(top) = items.first() else {
        let keys = Span::styled(format!("   {KEYS}"), style::dim());
        let what = if home::loading(&model.data) {
            "Home is loading"
        } else if model.data.home_remote && !model.data.home_fresh {
            "not updated"
        } else if model.data.live.stored_at.is_none() {
            style::READING
        } else {
            "nothing waits on a human"
        };
        return Line::from(vec![Span::styled(format!("      {what}"), style::dim()), keys]);
    };
    let keys = Span::styled(format!("   {} · {KEYS}", top.why.keys()), style::dim());
    let mut text = top.text.clone();
    if let Some(always) = top
        .request
        .as_ref()
        .filter(|(_, settled)| settled.is_none())
        .and_then(|(request, _)| request.label(ants_proto::Verdict::AllowAlways))
    {
        text = format!("{text} · A always: {always}");
    }
    let text = crate::text::excerpt(&text, 120);
    let mut spans = vec![Span::raw("      ▸ ")];
    if model.data.home_remote && !model.data.home_fresh {
        spans.push(Span::styled("not updated · ", style::dim()));
    }
    spans.extend([
        Span::styled(format!("{} ", top.why.label()), Style::new().fg(top.why.color())),
        Span::raw(format!("{}: {text}", model.data.title(&top.thread))),
        keys,
    ]);
    Line::from(spans)
}

impl Model {
    /// Take `key` in the pane: on the top home item as home takes it, Enter opening it in the full view, as replying
    /// does.
    pub(super) fn compact_key(&mut self, key: Key, now: DateTime<Utc>) -> Option<Action> {
        match key {
            Key::Char('q') => return self.quit(now),
            Key::Char('R') => return Some(Action::Refresh),
            Key::Up | Key::Down | Key::Char('j' | 'k') | Key::PageUp | Key::PageDown | Key::Home | Key::End => {
                return None;
            }
            // The digest, the credentials, the held messages and the tree are no keys of the top item, and the pane
            // has no room to draw them.
            Key::Tab | Key::Esc | Key::Char('s' | 'c' | 'o' | 't') => return None,
            _ => {}
        }
        // Home again, its selection on the top item.
        self.select(nav::Item::Home);
        if let Page::Home(home) = self.page() {
            home.compacted();
        }
        self.focus = Focus::View;
        let action = self.view_key(key, now);
        // Opened, replying in the bar, a request shown in full or an allow-all asked to confirm: the full view shows it.
        if key == Key::Enter || self.ui.bar.focused || self.asking().is_some_and(|a| a.full) || self.page().armed() {
            self.compact = false;
        }
        action
    }
}

#[cfg(test)]
mod tests {
    use ants_proto::{ApprovalRequest, ThreadId, Verdict};

    use super::*;
    use crate::test_support::live::{at, message, request, user};
    use crate::test_support::model;
    use crate::tools::Update;

    fn pane(m: &Model, now: DateTime<Utc>) -> String {
        crate::test_support::render::rendered(140, 2, |f| crate::frame::draw(f, m, now))
    }

    #[test]
    fn an_empty_cached_home_shows_unknown_when_stale_and_nothing_waits_when_fresh() {
        use ants_proto::api::{AssistantBasis, Home, HomeEvidence, KeyStatus, Lookup};

        let mut m = model();
        m.compact = true;
        m.data.home_remote = true;
        assert!(pane(&m, at(1)).starts_with("ants ▸ Home is loading"), "{}", pane(&m, at(1)));
        m.data.home_source = Some((
            Home {
                colony: "colony".into(),
                human: "alice".into(),
                epoch: 1,
                revision: 1,
                authorization_epoch: 1,
                observed_at: at(1),
                basis: AssistantBasis::Excluded,
                count: Some(0),
                items: Vec::new(),
                evidence: HomeEvidence {
                    grant: Lookup::Absent { key: ants_proto::assistant_grant_key(&user("alice")), revision: 0 },
                    record: Lookup::NotQueried,
                    key_status: KeyStatus::NotQueried,
                    authorization_epoch: 1,
                },
            },
            Some(0),
        ));
        let stale = pane(&m, at(1));
        assert!(stale.starts_with("ants ▸ Home ?"), "{stale}");
        assert!(stale.contains("not updated"), "{stale}");
        m.data.home_fresh = true;
        let fresh = pane(&m, at(1));
        assert!(fresh.starts_with("ants ▸ nothing waits"), "{fresh}");
        assert!(!fresh.contains("not updated"), "{fresh}");
    }

    #[test]
    fn the_pane_counts_what_waits_names_the_working_ants_and_opens_the_top_item() {
        use ants_proto::api::Spent;

        let (asked, done) = (ThreadId::generate(), ThreadId::generate());
        let mut m = model();
        m.compact = true;
        let mut opening = message(1, &done, "alice", "dev-a", "deploy");
        opening.owner = Some(user("alice"));
        m.stored(vec![opening, message(2, &done, "dev-a", "alice", "deployed")], at(2));
        let shown = pane(&m, at(3));
        assert!(shown.starts_with("ants ▸ 1 finished │ no ant working │ $? today"), "{shown}");
        let keys = "r follow up · d mark done · z snooze · Enter open in the full view · q quit";
        assert!(shown.contains(&format!("▸ finished deploy: dev-a answered   {keys}")), "{shown}");

        let push =
            ApprovalRequest { thread_id: asked.clone(), ..request("dev-a", "git push", vec![Verdict::AllowOnce]) };
        m.data.live.approval(&Update::Pending(push.clone()));
        m.data.cards.today = Some(vec![(user("dev-a"), Spent { tokens: 10, cost: 4.12 })]);
        let mut entry = crate::test_support::colony::entry("scout", 60, 5, at(0));
        entry.activity = ants_proto::Activity::Working;
        m.data.live.colony(vec![entry], at(3));
        let shown = pane(&m, at(3));
        assert!(shown.starts_with("ants ▸ 1 approve · 1 finished │ ◐ scout │ $4.12 today"), "{shown}");
        assert!(shown.contains("▸ approve "), "{shown}");

        assert_eq!(m.key(Key::Down, at(3)), None);
        assert_eq!(m.key(Key::Char('r'), at(3)), Some(Action::Decide(Box::new(push.clone()), Verdict::Reject)));
        let storing = format!("storing the decision on request {}…", crate::tools::qualified(&push));
        assert!(pane(&m, at(3)).contains(&storing), "the top request is answered in the pane");
        m.take(crate::live::Event::Decided(Err(anyhow::anyhow!("request was already answered"))), at(3));
        assert!(m.asking().is_none() && pane(&m, at(3)).contains("request was already answered"));
        assert_eq!(m.key(Key::Enter, at(3)), None);
        assert!(!m.compact && m.asking().is_some_and(|a| a.full), "the request in full in the full view");
        assert_eq!(m.key(Key::Enter, at(3)), Some(Action::Open(asked.clone())), "its thread");
        assert!(matches!(m.page(), Page::Thread(page) if page.history.thread == asked));
    }

    #[test]
    fn s_opens_no_digest_the_pane_could_not_draw() {
        let thread = ThreadId::generate();
        let mut m = model();
        m.compact = true;
        let mut opening = message(1, &thread, "alice", "dev-a", "deploy");
        opening.owner = Some(user("alice"));
        m.stored(vec![opening, message(2, &thread, "dev-a", "alice", "deployed")], at(2));
        let before = pane(&m, at(3));
        assert_eq!(m.key(Key::Char('s'), at(3)), None, "no digest asked for");
        assert!(m.compact && !m.digest_shown(), "nor opened unseen");
        assert_eq!(pane(&m, at(3)), before);
        assert_eq!(m.key(Key::Enter, at(3)), Some(Action::Open(thread)), "Enter opens the top item, not a digest's");
        assert!(!m.compact && !m.digest_shown());
    }

    /// A pane whose top item is the thread returned, finished.
    fn pane_with_a_finished_thread() -> (Model, ThreadId) {
        let thread = ThreadId::generate();
        let mut m = model();
        m.compact = true;
        let mut opening = message(1, &thread, "alice", "dev-a", "deploy");
        opening.owner = Some(user("alice"));
        m.stored(vec![opening, message(2, &thread, "dev-a", "alice", "deployed")], at(2));
        (m, thread)
    }

    /// `key`, no key of the top item, opens no page the pane could not draw.
    fn opens_no_page(key: char) {
        let (mut m, thread) = pane_with_a_finished_thread();
        let before = pane(&m, at(3));
        assert_eq!(m.key(Key::Char(key), at(3)), None);
        assert!(m.compact && matches!(m.page(), Page::Home(_)), "{key} opened a page unseen");
        assert_eq!(pane(&m, at(3)), before);
        assert_eq!(m.key(Key::Enter, at(3)), Some(Action::Open(thread)), "Enter opens the top item, no other page's");
    }

    #[test]
    fn c_opens_no_credentials_the_pane_could_not_draw() {
        opens_no_page('c');
    }

    #[test]
    fn o_opens_no_held_messages_the_pane_could_not_draw() {
        opens_no_page('o');
    }

    #[test]
    fn t_opens_no_tree_the_pane_could_not_draw() {
        opens_no_page('t');
    }

    #[test]
    fn z_asks_in_the_pane_how_long_to_snooze_the_top_item_and_takes_what_is_typed() {
        use crate::acts::Change;

        let (mut m, thread) = pane_with_a_finished_thread();
        assert_eq!(m.key(Key::Char('z'), at(3)), None);
        assert!(m.compact && pane(&m, at(3)).contains("snooze deploy for (at most 7d): 1h"), "{}", pane(&m, at(3)));
        // Keys of home's items, typed into the prompt.
        for typed in ['2', 'd'] {
            assert_eq!(m.key(Key::Char(typed), at(3)), None);
        }
        assert!(m.compact && pane(&m, at(3)).contains("snooze deploy for (at most 7d): 2d"), "{}", pane(&m, at(3)));
        let until = at(3) + chrono::TimeDelta::days(2);
        assert_eq!(m.key(Key::Enter, at(3)), Some(Action::Change(thread, Change::Snooze(Some(until)), 2)));
        assert!(m.compact, "snoozed in the pane");
        assert!(pane(&m, at(4)).contains("nothing waits"), "{}", pane(&m, at(4)));

        let (mut m, thread) = pane_with_a_finished_thread();
        assert_eq!(m.key(Key::Char('z'), at(3)), None);
        assert_eq!(m.key(Key::Esc, at(3)), None);
        assert!(m.compact && pane(&m, at(3)).contains("▸ finished deploy"), "Esc keeps it: {}", pane(&m, at(3)));
        assert_eq!(m.key(Key::Enter, at(3)), Some(Action::Open(thread)));
    }

    #[test]
    fn a_top_tool_request_names_what_allow_always_allows() {
        let mut m = model();
        m.compact = true;
        let push = request("dev-a", "git push", vec![Verdict::AllowAlways])
            .labelled([(Verdict::AllowAlways, "Yes, and don't ask again".to_owned())].into());
        m.data.live.approval(&Update::Pending(push));
        let shown = pane(&m, at(3));
        assert!(shown.contains("dev-a asks to run execute: git push · A always: Yes, and don't ask again"), "{shown}");
    }

    #[test]
    fn a_top_tool_request_too_long_for_the_pane_opens_in_full_on_its_keys() {
        let mut m = model();
        let mut push = request("dev-a", "git push", vec![Verdict::AllowOnce]);
        push.tool.input = Some(serde_json::json!({ "command": "echo long ".repeat(20) }).to_string());
        m.data.live.approval(&Update::Pending(push.clone()));
        let _ = crate::test_support::render::rendered(140, 30, |f| crate::frame::draw(f, &m, at(3)));
        m.compact = true;
        assert_eq!(m.key(Key::Char('a'), at(3)), None);
        assert!(!m.compact && m.asking().is_some_and(|a| a.full), "the request in full in the full view");
        assert_eq!(m.key(Key::Char('a'), at(3)), Some(Action::Decide(Box::new(push), Verdict::AllowOnce)));
    }
}
