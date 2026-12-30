//! What the daemon keeps on disk of an ant's worktrees, in `<home>/worktrees.json`: when each thread last worked, the
//! task it works on, the size last measured, why a worktree is kept, the branches of worktrees removed, the merged
//! pull requests checked, and the disk's free space at the last sweep.
//!
//! Only a cache: a missing or corrupt file is warned of and read as empty, and what it held is found again by the next
//! sweep, so it never keeps a daemon from starting. A save writes a file beside it, syncs it and renames it over the
//! file, so a reader (`ants doctor`) never sees half a file. One [`Store`] serves the daemon's readers and writers of an
//! ant's file, keeping the state in memory and saving it as a whole.

use std::collections::BTreeMap;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use ants_proto::{TaskId, ThreadId};
use anyhow::{Context as _, Result};
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};

use crate::sync::MutexExt as _;

/// The file's name in an ant's home.
pub const FILE: &str = "worktrees.json";

pub(super) const PROCESS_WORKING: &str = "is working in the checkout";
pub(super) const PROCESS_UNAVAILABLE: &str = "could not check processes working in the checkout:";

/// Whether `why` says a process is working (true), or its listing could not be read (false).
pub fn process_reason(why: &str) -> Option<bool> {
    if why.starts_with(PROCESS_UNAVAILABLE) {
        Some(false)
    } else if why
        .strip_prefix("process ")
        .and_then(|rest| rest.strip_suffix(PROCESS_WORKING))
        .is_some_and(|pid| pid.trim().parse::<i32>().is_ok())
    {
        Some(true)
    } else {
        None
    }
}

/// The file's layout; a file of another version is read as empty.
const VERSION: u32 = 1;

/// How much older than the one it replaces a thread's `last_active_at` must be for [`Store::touch`] to ask for a save:
/// a thread working is noted in memory at once, and in the file at least this long after the last time.
const TOUCH_SAVES_AFTER: Duration = Duration::seconds(60);

/// The file's content.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct State {
    pub version: u32,
    /// When the last sweep ended.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub swept_at: Option<DateTime<Utc>>,
    /// The ant's `worktree_cap` at the last sweep.
    #[serde(default)]
    pub cap_bytes: u64,
    /// What the ant's worktrees took at the last sweep.
    #[serde(default)]
    pub total_bytes: u64,
    /// Whether worktrees that could not go (live or holding unsaved work) took more than the cap at the last sweep.
    #[serde(default)]
    pub over_cap: bool,
    /// The disk's space at the last sweep.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk_floor: Option<DiskFloor>,
    /// The worktrees by thread.
    #[serde(default)]
    pub worktrees: BTreeMap<ThreadId, Worktree>,
    /// The branches of the worktrees removed, by thread, for making the worktree again.
    #[serde(default)]
    pub removed: BTreeMap<ThreadId, Removed>,
    /// The merged pull requests found by their URL; a merged one never changes.
    #[serde(default)]
    pub merged_prs: BTreeMap<String, MergedPr>,
    /// Scratch Cargo targets reclaimed by the machine's sweep, with when they were removed.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub scratch_targets: BTreeMap<PathBuf, DateTime<Utc>>,
}

impl Default for State {
    fn default() -> Self {
        Self {
            version: VERSION,
            swept_at: None,
            cap_bytes: 0,
            total_bytes: 0,
            over_cap: false,
            disk_floor: None,
            worktrees: BTreeMap::new(),
            removed: BTreeMap::new(),
            merged_prs: BTreeMap::new(),
            scratch_targets: BTreeMap::new(),
        }
    }
}

/// The free space of the disk the worktrees are on, as the last sweep read it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiskFloor {
    pub free_bytes: u64,
    pub total_bytes: u64,
    pub free_percent: u8,
    pub below_floor: bool,
    /// The floor held, as a share in whole percent: none from a sweep before it was told.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub floor_percent: Option<u8>,
    /// The floor held as a size, when one is set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub floor_bytes: Option<u64>,
}

/// What is known of one thread's worktree.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Worktree {
    /// The task the thread works on, once known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<TaskId>,
    /// Whether `task` was looked for: a thread known to work on no task stays `task: None` with this set.
    #[serde(default)]
    pub task_checked: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_bytes: Option<u64>,
    /// When `size_bytes` was measured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_at: Option<DateTime<Utc>>,
    /// When a prompt of the thread last started or ended.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_active_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<Kind>,
    /// What would be lost, for a worktree kept.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub why: Option<String>,
    /// When the sweep last deleted its cargo `target/` for room.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_reclaimed_at: Option<DateTime<Utc>>,
}

/// How a worktree stood at the last sweep.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    /// Work is in flight on its thread.
    Live,
    /// Its task is lost or stalled and stays with the ant.
    ActiveTask,
    /// Nothing runs and nothing is lost by removing it.
    Idle,
    /// Kept because removing it would lose work.
    KeptUnsaved,
}

/// A worktree removed: what makes it again.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Removed {
    pub branch: String,
    /// Whether the worktree was on a detached `HEAD`, so `branch` is only the thread's own.
    #[serde(default)]
    pub detached: bool,
    pub removed_at: DateTime<Utc>,
}

/// The commits a merged pull request landed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MergedPr {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merge: Option<String>,
}

impl State {
    /// How long a [`Removed`] is kept: three times what a session lives.
    pub const REMOVED_KEPT: Duration = Duration::days(90);

    /// How long a reclaimed scratch Cargo target is reported.
    pub const SCRATCH_TARGETS_KEPT: Duration = Duration::days(7);

    /// The file in `home`, read as the state: nothing when it is not there, an error when it cannot be read or is not
    /// of this layout. What a reader that must not guess (a doctor) asks for.
    pub fn read(home: &Path) -> Result<Option<Self>> {
        let path = home.join(FILE);
        let text = match std::fs::read_to_string(&path) {
            Ok(text) => text,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e).with_context(|| format!("reading {}", path.display())),
        };
        let state: Self = serde_json::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
        anyhow::ensure!(state.version == VERSION, "{} is of version {}, not {VERSION}", path.display(), state.version);
        Ok(Some(state))
    }

    /// [`State::read`], warning of a file it cannot read and taking it as empty.
    pub fn load(home: &Path) -> Self {
        match Self::read(home) {
            Ok(state) => state.unwrap_or_default(),
            Err(e) => {
                tracing::warn!(error = format!("{e:#}"), "reading the state of the worktrees; starting it again");
                Self::default()
            }
        }
    }

    /// Note that a prompt of `thread` started or ended at `at`. True when the file should be saved for it: the thread
    /// had no time noted, or one `TOUCH_SAVES_AFTER` older.
    pub fn touch(&mut self, thread: &ThreadId, at: DateTime<Utc>) -> bool {
        let entry = self.worktrees.entry(thread.clone()).or_default();
        let save = entry.last_active_at.is_none_or(|before| at - before >= TOUCH_SAVES_AFTER);
        entry.last_active_at = Some(entry.last_active_at.map_or(at, |before| before.max(at)));
        save
    }

    /// Note that `thread` works on `task`. True when that changed anything.
    pub fn record_task(&mut self, thread: &ThreadId, task: &TaskId) -> bool {
        let entry = self.worktrees.entry(thread.clone()).or_default();
        if entry.task.as_ref() == Some(task) && entry.task_checked {
            return false;
        }
        entry.task = Some(task.clone());
        entry.task_checked = true;
        true
    }

    /// Note that `thread` was looked at for a task: a thread with none stays without. True when that changed anything.
    pub fn note_checked(&mut self, thread: &ThreadId) -> bool {
        let entry = self.worktrees.entry(thread.clone()).or_default();
        !std::mem::replace(&mut entry.task_checked, true)
    }

    /// The task `thread` was noted to work on.
    pub fn task_of(&self, thread: &ThreadId) -> Option<&TaskId> {
        self.worktrees.get(thread)?.task.as_ref()
    }

    /// When a prompt of `thread` last started or ended, as noted.
    pub fn last_active(&self, thread: &ThreadId) -> Option<DateTime<Utc>> {
        self.worktrees.get(thread)?.last_active_at
    }

    /// Forget what is no longer needed at `now`: branches removed longer ago than [`State::REMOVED_KEPT`], scratch
    /// targets reclaimed longer ago than [`State::SCRATCH_TARGETS_KEPT`], and merged pull requests `linked` does not
    /// tell of (a URL linked by the task of a worktree on disk).
    pub fn prune(&mut self, now: DateTime<Utc>, linked: impl Fn(&str) -> bool) {
        self.removed.retain(|_, removed| now - removed.removed_at < Self::REMOVED_KEPT);
        self.scratch_targets.retain(|_, removed| now - *removed <= Self::SCRATCH_TARGETS_KEPT);
        self.merged_prs.retain(|url, _| linked(url));
    }

    fn to_json(&self) -> Result<Vec<u8>> {
        let mut json = serde_json::to_vec_pretty(self).context("writing the state of the worktrees")?;
        json.push(b'\n');
        Ok(json)
    }
}

/// An ant's [`State`], in memory and in its file, for the daemon's readers and writers.
pub struct Store {
    path: PathBuf,
    state: Mutex<Memory>,
    /// Held across a save, so saves reach the file in the order they were made.
    saving: tokio::sync::Mutex<()>,
}

struct Memory {
    state: State,
    /// Changed since it was last saved.
    dirty: bool,
}

impl Store {
    /// The state in `home`'s file ([`State::load`]).
    pub fn open(home: &Path) -> Self {
        Self::of(home, State::load(home))
    }

    fn of(home: &Path, state: State) -> Self {
        Self {
            path: home.join(FILE),
            state: Mutex::new(Memory { state, dirty: false }),
            saving: tokio::sync::Mutex::new(()),
        }
    }

    /// The state as it is in memory.
    pub fn snapshot(&self) -> State {
        self.state.locked().state.clone()
    }

    /// Change the state in memory, `change` telling whether it changed anything; it is saved by the next
    /// [`Store::save`].
    pub fn change<T>(&self, change: impl FnOnce(&mut State) -> (T, bool)) -> T {
        let mut memory = self.state.locked();
        let (out, changed) = change(&mut memory.state);
        memory.dirty |= changed;
        out
    }

    /// [`State::touch`] at `at`, noting a save is due when it asks for one.
    pub fn touch(&self, thread: &ThreadId, at: DateTime<Utc>) -> bool {
        self.change(|state| {
            let save = state.touch(thread, at);
            (save, save)
        })
    }

    /// [`State::record_task`]; true when it changed anything.
    pub fn record_task(&self, thread: &ThreadId, task: &TaskId) -> bool {
        self.change(|state| {
            let changed = state.record_task(thread, task);
            (changed, changed)
        })
    }

    /// Note that `thread`'s worktree was just made, so a thread no task was noted for works on none: the sweep need not
    /// look for it among the tasks. The thread's task, if it has one, was noted before ([`Store::record_task`]).
    pub fn note_new(&self, thread: &ThreadId) {
        self.change(|state| ((), state.note_checked(thread)));
    }

    /// Forget what is noted of `thread`'s worktree, as once it is removed.
    pub fn forget_worktree(&self, thread: &ThreadId) {
        self.change(|state| ((), state.worktrees.remove(thread).is_some()));
    }

    /// The merged pull request found at `url`, as noted.
    pub fn merged_pr(&self, url: &str) -> Option<MergedPr> {
        self.state.locked().state.merged_prs.get(url).cloned()
    }

    /// Note that the pull request at `url` merged so.
    pub fn record_merged_pr(&self, url: &str, merged: MergedPr) {
        self.change(|state| {
            let changed = state.merged_prs.insert(url.to_owned(), merged.clone()) != Some(merged);
            ((), changed)
        });
    }

    /// How `thread`'s worktree was removed, if it was and has not been made again.
    pub fn removed(&self, thread: &ThreadId) -> Option<Removed> {
        self.state.locked().state.removed.get(thread).cloned()
    }

    /// Note that `thread`'s worktree was removed, for making it again.
    pub fn record_removed(&self, thread: &ThreadId, removed: Removed) {
        self.change(|state| {
            state.removed.insert(thread.clone(), removed);
            ((), true)
        });
    }

    /// Forget that `thread`'s worktree was removed, as when making it again, or its removal failed.
    pub fn forget_removed(&self, thread: &ThreadId) {
        self.change(|state| ((), state.removed.remove(thread).is_some()));
    }

    /// Whether the state in memory is not in the file.
    pub fn is_dirty(&self) -> bool {
        self.state.locked().dirty
    }

    /// Write the state to its file if it changed since the last save: a file beside it written and synced, then renamed
    /// over it. A failed save leaves the state changed, to be saved again.
    pub async fn save(&self) -> Result<()> {
        let _saving = self.saving.lock().await;
        let json = {
            let mut memory = self.state.locked();
            if !memory.dirty {
                return Ok(());
            }
            memory.dirty = false;
            memory.state.to_json()?
        };
        let path = self.path.clone();
        let written = tokio::task::spawn_blocking(move || write_atomic(&path, &json)).await;
        let result = written.map_err(anyhow::Error::from).and_then(|written| written);
        if result.is_err() {
            self.state.locked().dirty = true;
        }
        result
    }

    /// [`Store::save`], warning of a failure.
    pub async fn save_or_warn(&self) {
        if let Err(e) = self.save().await {
            tracing::warn!(error = format!("{e:#}"), "saving the state of the worktrees");
        }
    }
}

/// Write `bytes` to `path` so it holds the old content or the new, never a part: to a file beside it, synced, then
/// renamed over it, and the directory synced where that can be.
fn write_atomic(path: &Path, bytes: &[u8]) -> Result<()> {
    let write = || -> std::io::Result<()> {
        let dir = path.parent().filter(|dir| !dir.as_os_str().is_empty()).unwrap_or(Path::new("."));
        std::fs::create_dir_all(dir)?;
        let new = path.with_extension("json.new");
        let mut file = std::fs::File::create(&new)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        std::fs::rename(&new, path).inspect_err(|_| {
            let _ = std::fs::remove_file(&new);
        })?;
        #[cfg(unix)]
        if let Ok(dir) = std::fs::File::open(dir) {
            let _ = dir.sync_all();
        }
        Ok(())
    };
    write().with_context(|| format!("writing {}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn thread() -> ThreadId {
        ThreadId::generate()
    }

    fn home(name: &str) -> PathBuf {
        ants_test_support::scratch_dir(name).canonicalize().unwrap()
    }

    fn at(text: &str) -> DateTime<Utc> {
        text.parse().unwrap()
    }

    #[tokio::test]
    async fn the_state_round_trips_through_its_file() {
        let home = home("worktrees-state-roundtrip");
        let (one, two) = (thread(), thread());
        let store = Store::open(&home);
        assert_eq!(store.snapshot(), State::default());
        assert!(!home.join(FILE).exists(), "opening writes nothing");

        let task: TaskId = "ants-vd4.2".parse().unwrap();
        store.record_task(&one, &task);
        store.touch(&one, at("2026-12-10T04:45:00Z"));
        store.change(|state| {
            state.swept_at = Some(at("2026-12-10T04:46:00Z"));
            state.cap_bytes = 100 << 30;
            state.total_bytes = 14_200_000_000;
            state.disk_floor = Some(DiskFloor {
                free_bytes: 62_000_000_000,
                total_bytes: 500_000_000_000,
                free_percent: 12,
                below_floor: true,
                floor_percent: Some(15),
                floor_bytes: Some(50 << 30),
            });
            state.worktrees.insert(
                two.clone(),
                Worktree {
                    task_checked: true,
                    branch: Some(format!("ants/dev/{two}")),
                    size_bytes: Some(3_200_000_000),
                    size_at: Some(at("2026-12-10T04:45:00Z")),
                    last_active_at: Some(at("2026-12-09T18:00:00Z")),
                    state: Some(Kind::KeptUnsaved),
                    why: Some("2 modified files".to_owned()),
                    target_reclaimed_at: Some(at("2026-12-10T04:46:00Z")),
                    ..Worktree::default()
                },
            );
            state.removed.insert(
                thread(),
                Removed { branch: "fix/custom".to_owned(), detached: false, removed_at: at("2026-12-10T04:45:00Z") },
            );
            state.merged_prs.insert(
                "https://github.com/org/repo/pull/42".to_owned(),
                MergedPr { head: Some("abc123".to_owned()), merge: None },
            );
            ((), true)
        });
        store.save().await.unwrap();
        let saved = store.snapshot();
        assert_eq!(State::read(&home).unwrap(), Some(saved.clone()));
        assert_eq!(State::load(&home), saved);
        assert_eq!(saved.task_of(&one), Some(&task));
        assert_eq!(saved.last_active(&one), Some(at("2026-12-10T04:45:00Z")));
        let text = std::fs::read_to_string(home.join(FILE)).unwrap();
        assert!(text.contains("\"state\": \"kept_unsaved\"") && text.contains("\"version\": 1"), "{text}");
        assert!(!text.contains("\"merge\""), "an unknown merge commit is left out: {text}");
        assert!(!home.join("worktrees.json.new").exists());
        assert_eq!(Store::open(&home).snapshot(), saved, "a new store reads what the last saved");
    }

    #[tokio::test]
    async fn a_save_writes_only_what_changed_and_a_failed_one_is_made_again() {
        let home = home("worktrees-state-save");
        let store = Store::open(&home);
        store.save().await.unwrap();
        assert!(!home.join(FILE).exists(), "nothing changed, nothing written");
        let one = thread();
        assert!(store.touch(&one, at("2026-12-10T10:00:00Z")), "a thread not noted before asks for a save");
        assert!(store.is_dirty());
        store.save().await.unwrap();
        assert!(!store.is_dirty());
        let modified = || std::fs::metadata(home.join(FILE)).unwrap().modified().unwrap();
        let first = modified();
        store.save().await.unwrap();
        assert_eq!(modified(), first, "no change, no write");

        std::fs::create_dir(home.join("worktrees.json.new")).unwrap();
        store.touch(&one, at("2026-12-10T11:00:00Z"));
        assert!(store.save().await.is_err(), "a file in the way");
        assert!(store.is_dirty(), "to be saved again");
        std::fs::remove_dir(home.join("worktrees.json.new")).unwrap();
        store.save().await.unwrap();
        assert_eq!(State::load(&home).last_active(&one), Some(at("2026-12-10T11:00:00Z")));
    }

    #[test]
    fn a_thread_that_worked_is_noted_at_once_and_saved_every_minute_or_so() {
        let mut state = State::default();
        let one = thread();
        assert!(state.touch(&one, at("2026-12-10T10:00:00Z")));
        assert!(!state.touch(&one, at("2026-12-10T10:00:30Z")), "too soon to save again");
        assert_eq!(state.last_active(&one), Some(at("2026-12-10T10:00:30Z")), "but noted");
        assert!(state.touch(&one, at("2026-12-10T10:01:30Z")));
        assert!(!state.touch(&one, at("2026-12-10T10:00:00Z")));
        assert_eq!(state.last_active(&one), Some(at("2026-12-10T10:01:30Z")), "never moved back");
    }

    #[test]
    fn the_task_of_a_thread_is_noted_once() {
        let mut state = State::default();
        let (one, a, b): (_, TaskId, TaskId) = (thread(), "ants-a".parse().unwrap(), "ants-b".parse().unwrap());
        assert!(state.record_task(&one, &a));
        assert!(!state.record_task(&one, &a));
        assert!(state.worktrees[&one].task_checked);
        assert!(state.record_task(&one, &b), "a thread that moves to another task");
        assert_eq!(state.task_of(&one), Some(&b));
        state.touch(&one, at("2026-12-10T10:00:00Z"));
        assert_eq!(state.task_of(&one), Some(&b), "a touch keeps the task");
    }

    #[test]
    fn what_is_old_or_unused_is_pruned() {
        let mut state = State::default();
        let (old, new) = (thread(), thread());
        let removed = |days: i64| Removed {
            branch: "b".to_owned(),
            detached: false,
            removed_at: at("2026-12-10T00:00:00Z") - Duration::days(days),
        };
        state.removed.insert(old, removed(91));
        state.removed.insert(new.clone(), removed(89));
        for url in ["https://a/pull/1", "https://a/pull/2"] {
            state.merged_prs.insert(url.to_owned(), MergedPr { head: None, merge: None });
        }
        state.prune(at("2026-12-10T00:00:00Z"), |url| url.ends_with('2'));
        assert_eq!(state.removed.keys().collect::<Vec<_>>(), [&new]);
        assert_eq!(state.merged_prs.keys().collect::<Vec<_>>(), ["https://a/pull/2"]);
    }

    #[test]
    fn scratch_targets_are_reported_for_seven_days() {
        let mut state = State::default();
        let now = at("2026-12-10T00:00:00Z");
        for (name, age) in [
            ("old", Duration::days(7) + Duration::seconds(1)),
            ("boundary", Duration::days(7)),
            ("new", Duration::days(6)),
        ] {
            state.scratch_targets.insert(PathBuf::from(name), now - age);
        }
        state.prune(now, |_| true);
        assert_eq!(state.scratch_targets.len(), 2);
        assert!(!state.scratch_targets.contains_key(Path::new("old")));
        assert!(state.scratch_targets.contains_key(Path::new("boundary")));
        assert!(state.scratch_targets.contains_key(Path::new("new")));
    }

    #[test]
    fn a_missing_or_corrupt_file_is_read_as_empty_but_a_doctor_can_tell() {
        let home = home("worktrees-state-corrupt");
        assert_eq!(State::read(&home).unwrap(), None);
        assert_eq!(State::load(&home), State::default());
        for bad in ["", "{", "[]", "{\"version\": 2}", "{\"version\": 1, \"worktrees\": {\"not a thread\": {}}}"] {
            std::fs::write(home.join(FILE), bad).unwrap();
            assert!(State::read(&home).is_err(), "{bad:?}");
            assert_eq!(State::load(&home), State::default(), "{bad:?}");
        }
        std::fs::write(home.join(FILE), "{\"version\": 1, \"unknown\": true}").unwrap();
        assert_eq!(State::read(&home).unwrap(), Some(State::default()), "a field of a later daemon is ignored");
    }
}
