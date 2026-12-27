//! The colony choices and selection shown by a terminal chat.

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
    /// The colonies with `names`, `active` the one connected to; `asked` whether `--colony` or `ANTS_COLONY` named it.
    pub fn of(names: impl IntoIterator<Item = String>, active: Option<&str>, asked: bool) -> Self {
        let names: Vec<_> = names.into_iter().collect();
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
    pub fn defined(&self) -> String {
        if self.names.is_empty() {
            return "the config file defines none (`ants colony add` or `ants login --colony` adds one)".to_owned();
        }
        format!("the config file defines {}", self.names.join(", "))
    }
}

#[cfg(test)]
mod tests {
    use super::Colonies;

    #[test]
    fn selection_names_a_single_colony_only_when_asked_and_lists_the_others() {
        let names = || ["home".to_owned(), "work".to_owned()];
        assert_eq!(Colonies::of(names().into_iter().take(1), Some("home"), false).mark(), "");
        assert_eq!(Colonies::of(names().into_iter().take(1), Some("home"), true).mark(), "[home] ");
        assert_eq!(Colonies::of(names(), None, true).mark(), "");
        let colonies = Colonies::of(names(), Some("home"), false);
        assert_eq!(colonies.mark(), "[home] ");
        assert_eq!(colonies.others().collect::<Vec<_>>(), ["work"]);
        assert!(Colonies::default().defined().contains("defines none"));
    }
}
