//! The schedule of the checks of an ant's conditions and watchers, kept out of its log ([`Checks`]): when each is next
//! checked, its checks in a row that saw no change or failed, why the latest failed, and a condition's last
//! observation. A check that changes nothing a firing depends on writes nothing to the log: the daemon serving the ant
//! keeps the schedule beside the ant's items, and in the ant's home ([`Home::checks`]) for its next start and for
//! `ants doctor`, whose credentials do not reach sense data. Each state holds for the revision of the reminder it was
//! kept at: once the reminder changed, as the ant or another daemon taking the ant over changed it, or with no state
//! kept, its checks start again from the reminder's own next due time and counts, so a daemon taking an ant over
//! checks each of its conditions at once.

use std::collections::HashMap;
use std::io;
use std::path::Path;
use std::sync::{Mutex, PoisonError};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::home::Home;
use crate::items::{Item, ItemId};

/// What the checks of one active condition or watcher saw lately.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CheckState {
    pub id: ItemId,
    /// Whether it is a watcher's; else a condition's.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub watcher: bool,
    pub title: String,
    /// What it checks, in a line: a watcher's command or `trail NAME`, a condition as JSON.
    pub what: String,
    /// The revision of the reminder it holds for.
    pub revision: u64,
    /// When it is next checked.
    pub next_due: DateTime<Utc>,
    /// Its checks in a row that saw no change, a failed one among them, which slow its checks.
    #[serde(default)]
    pub unchanged_checks: u64,
    /// Its checks in a row that failed.
    #[serde(default)]
    pub failed_checks: u64,
    /// Why the latest of them failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// When the first of them was checked.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failing_since: Option<DateTime<Utc>>,
    /// Whether the ant was told of a condition's checks failing since then ([`super::Failing`]).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub told: bool,
    /// What a condition's last check saw, which the next is compared with: of a command only the digest of its exit
    /// status and stdout.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observation: Option<Value>,
}

/// The [`CheckState`] of each active condition and watcher of an ant, as kept in its home.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CheckStatus {
    pub checked_at: DateTime<Utc>,
    pub checks: Vec<CheckState>,
}

/// The schedule of the checks of an ant's conditions and watchers, which its items carry ([`crate::store::Items`]).
#[derive(Debug, Default)]
pub struct Checks {
    states: Mutex<HashMap<ItemId, CheckState>>,
}

impl Checks {
    /// The schedule `status` kept; empty without one.
    pub fn new(status: Option<CheckStatus>) -> Self {
        let states = status.into_iter().flat_map(|status| status.checks).map(|state| (state.id.clone(), state));
        Self { states: Mutex::new(states.collect()) }
    }

    /// The state of the checks of reminder `item`, if one holds for its revision.
    pub(crate) fn of(&self, item: &Item) -> Option<CheckState> {
        self.states().get(&item.id).filter(|state| state.revision == item.revision).cloned()
    }

    /// Keep `state`, replacing the one before.
    pub(crate) fn keep(&self, state: CheckState) {
        self.states().insert(state.id.clone(), state);
    }

    /// Note that the ant was told of the checks of reminder `id` failing since `since`, unless they have not failed
    /// since then.
    pub(crate) fn told(&self, id: &ItemId, since: DateTime<Utc>) {
        if let Some(state) = self.states().get_mut(id).filter(|state| state.failing_since == Some(since)) {
            state.told = true;
        }
    }

    /// Keep those of `states` alone, by their reminders' ids.
    pub(crate) fn keep_only(&self, states: &[CheckState]) {
        let mut kept = self.states();
        kept.clear();
        kept.extend(states.iter().map(|state| (state.id.clone(), state.clone())));
    }

    fn states(&self) -> std::sync::MutexGuard<'_, HashMap<ItemId, CheckState>> {
        self.states.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The [`CheckStatus`] kept in `home`; none when there is none.
pub fn read_status(home: &Path) -> io::Result<Option<CheckStatus>> {
    let text = match std::fs::read(Home::new(home).checks()) {
        Ok(text) => text,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    serde_json::from_slice(&text).map(Some).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

/// Keep `status` in `home`, replacing the file whole, unsynced: it is written again after each check, and a schedule
/// lost starts again from the reminders.
pub fn write_status(home: &Path, status: &CheckStatus) -> io::Result<()> {
    let bytes = serde_json::to_vec_pretty(status).map_err(io::Error::other)?;
    crate::home::write_unsynced(&Home::new(home).checks(), &bytes)
}
