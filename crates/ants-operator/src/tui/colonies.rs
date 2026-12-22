//! Switching colonies inside `ants chat`: the colonies of the config file's `[colonies]` ([`Colonies`]), which the
//! header names once there are several, `/colony list` lists and `/colony use NAME`, or the palette's `switch colony
//! NAME`, switches to. A switch is session-local, leaving the config file as it is: the chat ends the session with the
//! old colony, dropping its connection, feeds and model whole, and starts a new one with the profile of the other
//! ([`super::run`]), so nothing the old colony showed carries over. A draft the bar keeps for another conversation is
//! put away only once `y` confirms it.

use ants_daemon::config::colonies::Profiles;
use ratatui::style::{Color, Style};
use ratatui::text::Line;

use super::command::Tone;
use super::model::{Action, Key, Model};

/// The colonies ants chat knows of, and the one it is connected to.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Colonies {
    /// The colony connected to, if the connection came from a profile of the config file.
    pub active: Option<String>,
    /// The colonies the config file defines.
    pub names: Vec<String>,
    /// Whether the header names the active colony: with several colonies defined, or one asked for with `--colony`.
    pub shown: bool,
}

impl Colonies {
    /// The colonies of `profiles`, `active` the one connected to; `asked` whether `--colony` or `ANTS_COLONY` named it.
    pub fn of(profiles: &Profiles, active: Option<&str>, asked: bool) -> Self {
        let names: Vec<String> = profiles.colonies.keys().cloned().collect();
        let shown = active.is_some() && (names.len() > 1 || asked);
        Self { active: active.map(str::to_owned), names, shown }
    }

    /// The header's mark of the colony: `[work] `, or nothing while the header does not name it.
    pub fn mark(&self) -> String {
        match &self.active {
            Some(active) if self.shown => format!("[{active}] "),
            _ => String::new(),
        }
    }

    /// The colonies other than the active one, where there is a choice.
    pub fn others(&self) -> impl Iterator<Item = &str> {
        let several = self.names.len() > 1;
        self.names.iter().map(String::as_str).filter(move |name| several && self.active.as_deref() != Some(name))
    }

    /// The names the config file defines, worded for a message.
    fn defined(&self) -> String {
        if self.names.is_empty() {
            return "the config file defines none (`ants colony add` or `ants login --colony` adds one)".to_owned();
        }
        format!("the config file defines {}", self.names.join(", "))
    }
}

/// `/colony use NAME` with drafts kept for other conversations, waiting for `y` to put them away and switch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Switching {
    name: String,
    drafts: usize,
}

impl Switching {
    /// The footer asking.
    pub fn line(&self) -> Line<'static> {
        let drafts = if self.drafts == 1 { "1 draft".to_owned() } else { format!("{} drafts", self.drafts) };
        let text = format!(
            " /colony use {}: {drafts} typed and not sent would be put away, and the colony's threads, channels and \
             ants leave the screen; y switches, any other key stays",
            self.name
        );
        Line::styled(text, Style::new().fg(Color::Yellow))
    }

    /// Take `key`: `y` puts the drafts away and switches, another key stays.
    pub fn key(self, key: Key, model: &mut Model) -> Option<Action> {
        if key != Key::Char('y') {
            model.ui.bar.set_status("staying in the colony", Tone::Done);
            return None;
        }
        model.put_drafts_away();
        Some(Action::Switch(self.name))
    }
}

impl Model {
    /// The action `/colony use NAME` takes, or why it cannot be taken: refused for an undefined colony or the one
    /// connected to, asking first when drafts for other conversations would be lost.
    pub(super) fn switch_to(&mut self, name: String) -> Result<Option<Action>, String> {
        let colonies = &self.data.colonies;
        if colonies.active.as_deref() == Some(name.as_str()) {
            return Err(format!("already in the colony {name}"));
        }
        if !colonies.names.contains(&name) {
            return Err(format!("no colony {name}: {}", colonies.defined()));
        }
        match self.ui.drafts.kept().filter(|(_, draft)| !draft.is_empty()).count() {
            0 => Ok(Some(Action::Switch(name))),
            drafts => {
                self.prompt = Some(super::model::Prompt::Switch(Switching { name, drafts }));
                Ok(None)
            }
        }
    }

    /// Forget what was typed and not sent, before the chat starts over in another colony: the bar's text and the
    /// drafts of the other conversations, which the chat keeps in its file as it ends.
    fn put_drafts_away(&mut self) {
        self.ui.bar.set_text("");
        self.ui.drafts.forget();
    }
}

#[cfg(test)]
mod tests {
    use ants_proto::ThreadId;

    use super::*;
    use crate::cmd::colony::ColonyCommand;
    use crate::test_support::live::at;
    use crate::tui::command::{Conversation, Draft};
    use crate::tui::exec::Job;
    use crate::tui::model::Prompt;
    use crate::tui::test_support::{model, screen};

    fn colonies(active: Option<&str>, shown: bool) -> Colonies {
        let names = ["home", "work"].map(str::to_owned).to_vec();
        Colonies { active: active.map(str::to_owned), names, shown }
    }

    fn run(m: &mut Model, text: &str) -> Option<Action> {
        m.follow_drafts();
        m.ui.bar.focused = true;
        m.ui.bar.set_text(text);
        m.key(Key::Enter, at(1))
    }

    #[test]
    fn the_header_names_the_colony_once_there_are_several() {
        let mut m = model();
        m.data.colonies = colonies(Some("work"), true);
        let shown = screen(&m, 80, 10, at(1));
        assert!(shown.contains(" ants · [work] alice@hub:4222 · home · "), "{shown}");
        m.data.colonies = colonies(Some("work"), false);
        assert!(screen(&m, 80, 10, at(1)).contains(" ants · alice@hub:4222 · home"), "one colony: no mark");
        m.data.colonies = colonies(None, false);
        assert!(screen(&m, 80, 10, at(1)).contains(" ants · alice@hub:4222 · home"), "no colony selected: no mark");
    }

    #[test]
    fn the_mark_shows_for_several_colonies_or_one_asked_for() {
        let mut profiles = Profiles::default();
        let colony = |name: &str| ants_daemon::config::colonies::Colony {
            name: name.to_owned(),
            nats: "nats://hub:4222".to_owned(),
            server: None,
            creds: "alice.creds".into(),
            js_domain: None,
            forge: None,
            auth_dir: None,
            config: None,
        };
        profiles.colonies.insert("work".to_owned(), colony("work"));
        assert_eq!(Colonies::of(&profiles, Some("work"), false).mark(), "", "one colony, not asked for");
        assert_eq!(Colonies::of(&profiles, Some("work"), true).mark(), "[work] ", "one colony, asked for");
        assert_eq!(Colonies::of(&profiles, None, true).mark(), "", "none selected");
        profiles.colonies.insert("home".to_owned(), colony("home"));
        assert_eq!(Colonies::of(&profiles, Some("home"), false).mark(), "[home] ", "several");
    }

    #[test]
    fn colony_list_and_use_are_taken_in_the_chat_and_add_and_remove_are_not() {
        let mut m = model();
        m.data.colonies = colonies(Some("home"), true);
        let list = Job::ColonyList { active: Some("home".to_owned()), json: false };
        assert_eq!(run(&mut m, "/colony list"), Some(Action::Run(list, "/colony list".to_owned())));
        let json = Job::ColonyList { active: Some("home".to_owned()), json: true };
        assert_eq!(run(&mut m, "/colony list --json"), Some(Action::Run(json, "/colony list --json".to_owned())));
        assert_eq!(run(&mut m, "/colony use work"), Some(Action::Switch("work".to_owned())));
        assert!(!m.ui.bar.focused && m.ui.bar.is_empty(), "the command leaves the bar");
        let add = ColonyCommand::Remove { name: "work".to_owned() };
        assert!(matches!(add, ColonyCommand::Remove { .. }));
        assert_eq!(run(&mut m, "/colony remove work"), None);
        let said = m.ui.bar.status.as_ref().unwrap().text.clone();
        assert!(said.contains("ants colony remove"), "{said}");
    }

    #[test]
    fn a_switch_to_no_colony_or_the_active_one_is_refused() {
        let mut m = model();
        m.data.colonies = colonies(Some("home"), true);
        assert_eq!(run(&mut m, "/colony use play"), None);
        assert_eq!(m.ui.bar.status.as_ref().unwrap().text, "no colony play: the config file defines home, work");
        assert_eq!(run(&mut m, "/colony use home"), None);
        assert_eq!(m.ui.bar.status.as_ref().unwrap().text, "already in the colony home");
        let mut single = model();
        assert_eq!(run(&mut single, "/colony use work"), None);
        let said = single.ui.bar.status.as_ref().unwrap().text.clone();
        assert!(said.contains("defines none"), "{said}");
    }

    #[test]
    fn drafts_for_other_conversations_wait_for_a_y_before_the_switch_puts_them_away() {
        let mut m = model();
        m.data.colonies = colonies(Some("home"), true);
        let thread = ThreadId::generate();
        m.ui.drafts.keep(Conversation::Thread(thread), Draft::of("half a thought", None, None));
        assert_eq!(run(&mut m, "/colony use work"), None);
        assert!(matches!(m.prompt, Some(Prompt::Switch(_))), "asks: {:?}", m.prompt);
        assert_eq!(m.key(Key::Char('n'), at(2)), None);
        assert!(m.prompt.is_none());
        assert_eq!(m.ui.drafts.kept().count(), 1, "kept when the answer is no");
        assert_eq!(run(&mut m, "/colony use work"), None);
        assert_eq!(m.key(Key::Char('y'), at(2)), Some(Action::Switch("work".to_owned())));
        assert_eq!(m.ui.drafts.kept().count(), 0, "put away");
    }

    #[test]
    fn the_palette_offers_a_switch_to_each_other_colony() {
        let mut m = model();
        m.data.colonies = colonies(Some("home"), true);
        m.key(Key::Char('/'), at(1));
        let words = |m: &Model| m.palette(at(1)).into_iter().map(|e| e.word).collect::<Vec<_>>();
        crate::tui::test_support::typed(&mut m, "switch");
        assert_eq!(words(&m), ["switch colony work"]);
        assert_eq!(m.key(Key::Enter, at(1)), Some(Action::Switch("work".to_owned())));
        assert!(!m.ui.bar.focused && m.ui.bar.is_empty());
        let mut single = model();
        single.key(Key::Char('/'), at(1));
        crate::tui::test_support::typed(&mut single, "switch");
        assert!(words(&single).is_empty(), "no choice, no entry");
    }
}
