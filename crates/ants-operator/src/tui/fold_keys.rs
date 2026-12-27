//! The model's keys for the shared fold choices.

use chrono::{DateTime, Utc};

use super::model::{Action, Key, Level, Model, Page};
use ants_tui::fold::{NAV_FROM, NAV_KEY, PANEL_FROM, PANEL_KEY, flip};

impl Model {
    pub(in crate::tui) fn fold_key(&mut self, key: Key, now: DateTime<Utc>) -> Option<Action> {
        let width = self.ui.fold.width();
        let what = match key {
            NAV_KEY => {
                self.ui.fold.folds.nav = flip(self.ui.fold.folds.nav, width, NAV_FROM);
                if self.ui.fold.nav(width) { "the nav shows" } else { "the nav folds: Tab shows it" }
            }
            PANEL_KEY if matches!(self.page(), Page::Thread(_)) => {
                self.ui.fold.folds.panel = flip(self.ui.fold.folds.panel, width, PANEL_FROM);
                if self.ui.fold.panel(width) { "the side panel shows" } else { "the side panel folds" }
            }
            _ => return None,
        };
        let follows =
            if key == NAV_KEY { self.ui.fold.folds.nav.is_none() } else { self.ui.fold.folds.panel.is_none() };
        let what = if follows { format!("{what}, as the width has it") } else { what.to_owned() };
        self.notify(what, Level::Info, now);
        Some(Action::KeepFolds(self.ui.fold.folds.clone()))
    }
}
