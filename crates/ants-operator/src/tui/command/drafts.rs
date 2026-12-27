//! The model's conversation and the command bar's drafts in the shared TUI.

use crate::tui::model::{Model, Page};
pub use ants_tui::command::Conversation;

impl Model {
    /// The conversation shown, which the bar's text belongs to.
    pub fn conversation(&self) -> Conversation {
        match self.page() {
            Page::Thread(page) => Conversation::Thread(page.history.thread.clone()),
            Page::Channel(page) => Conversation::Channel(page.channel.clone()),
            Page::Dm(page) => Conversation::Person(page.with.clone()),
            _ => Conversation::None,
        }
    }

    /// Have the bar hold the draft of the conversation shown, keeping that of the one it held.
    pub fn follow_drafts(&mut self) {
        let here = self.conversation();
        let bar = &mut self.ui.bar;
        self.ui.drafts.follow(here, |draft| {
            let left = bar.swap(draft);
            (left, !bar.is_empty())
        });
        self.ui.drafts.held(!self.ui.bar.is_empty());
    }
}

#[cfg(test)]
mod tests {
    use ants_proto::ThreadId;

    use super::*;
    use crate::test_support::live::{at, message};
    use crate::tui::exec::{Job, Outcome};
    use crate::tui::model::{Action, Key};
    use crate::tui::test_support::{model, typed};
    use crate::tui::work::Filter;
    use crate::tui::{thread, work};

    fn show(m: &mut Model, thread: &ThreadId) {
        m.pages.truncate(1);
        m.pages.push(Page::Thread(thread::Page::new(thread.clone())));
        m.follow_drafts();
    }

    #[test]
    fn a_draft_stays_with_the_conversation_it_was_typed_in() {
        let (a, b) = (ThreadId::generate(), ThreadId::generate());
        let mut m = model();
        m.stored(vec![message(1, &a, "alice", "dev-a", "deploy"), message(2, &b, "alice", "dev-b", "docs")], at(1));
        show(&mut m, &a);
        m.ui.bar.focused = true;
        typed(&mut m, "ship it");
        assert!(m.ui.drafts.holds(&Conversation::Thread(a.clone())));
        show(&mut m, &b);
        assert!(m.ui.bar.is_empty(), "thread B shows its own draft");
        assert_eq!(m.bar_title(), "reply on \"docs\"");
        m.ui.bar.focused = true;
        assert_eq!(m.key(Key::Enter, at(1)), None, "nothing to send on B");
        assert!(m.ui.drafts.holds(&Conversation::Thread(a.clone())) && !m.ui.drafts.holds(&Conversation::None));
        m.pages.push(Page::Work(work::Page::new(Filter::default())));
        m.follow_drafts();
        let shown = crate::test_support::render::rendered(120, 32, |f| crate::tui::frame::draw(f, &m, at(1)));
        assert!(shown.contains("deploy ✎"), "the lists mark it: {shown}");
        show(&mut m, &a);
        assert_eq!(m.ui.bar.text(), "ship it", "back on A");
        let Some(Action::Run(Job::Reply { thread, .. }, _)) = m.key(Key::Enter, at(1)) else { panic!() };
        assert_eq!(thread, a);
    }

    #[test]
    fn a_failed_send_comes_back_as_the_draft_of_its_conversation() {
        let (a, b) = (ThreadId::generate(), ThreadId::generate());
        let mut m = model();
        show(&mut m, &a);
        m.ui.bar.focused = true;
        typed(&mut m, "ship it");
        let Some(Action::Run(_, text)) = m.key(Key::Enter, at(1)) else { panic!() };
        show(&mut m, &b);
        typed(&mut m, "and the docs");
        m.outcome(Outcome { result: Err(anyhow::anyhow!("no route")), text, quoting: None, answered: None });
        assert_eq!(m.ui.bar.text(), "and the docs", "B keeps its draft");
        show(&mut m, &a);
        assert_eq!(m.ui.bar.text(), "ship it", "A has the text back");
    }
}
