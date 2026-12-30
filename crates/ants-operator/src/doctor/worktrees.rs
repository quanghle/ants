//! The worktrees of the machine's ants: how much disk each ant's take against its `worktree_cap`, the ones kept because
//! removing them would lose work, those of retired ants, and the machine's free disk against the floor the daemon keeps.
//!
//! Only what the daemon's sweep wrote to `<home>/worktrees.json` and one directory listing and one system call per
//! file system are read: no worktree is walked, no git run and nothing asked of the network.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use ants_daemon::config::Ant;
use ants_daemon::monitoring::storage::{format_size, show_size};
use ants_daemon::worktrees::disk::{self, Floor, Space};
use ants_daemon::worktrees::state::{FILE, Kind, State};
use chrono::{DateTime, Utc};

use super::Check;
use super::ants::ant_home;
use crate::text::{short, since};

/// The checks of `ants`' worktrees: one per ant with worktrees (or a state file of them) in its home, one per retired ant
/// whose home keeps worktrees, and one per file system holding them. Look for retired ants only in the configured colony.
pub(super) fn check_worktrees(ants: &[Ant], agents: Option<&Path>, now: DateTime<Utc>) -> Vec<Check> {
    let homes: Vec<Homed> = ants.iter().filter_map(Homed::of).collect();
    let mut checks: Vec<Check> = homes.iter().map(|homed| homed.check(now)).collect();
    let mut scratch = BTreeMap::new();
    for homed in &homes {
        if let Ok(Some(state)) = &homed.state {
            for (path, at) in &state.scratch_targets {
                scratch.entry(path.clone()).and_modify(|old: &mut DateTime<Utc>| *old = (*old).max(*at)).or_insert(*at);
            }
        }
    }
    if !scratch.is_empty() {
        let paths = scratch
            .iter()
            .map(|(path, at)| format!("{} ({} ago)", path.display(), short(since(*at, now))))
            .collect::<Vec<_>>()
            .join("; ");
        checks.push(Check::ok("worktree scratch targets", format!("reclaimed scratch Cargo targets: {paths}")));
    }
    checks.extend(check_retired(ants, agents));
    checks.extend(check_floors(&homes));
    checks
}

/// An ant's home with what is found of its worktrees.
struct Homed {
    name: String,
    home: PathBuf,
    cap: u64,
    /// The ant's file's `[worktree_sweep]` table.
    sweep: ants_daemon::worktrees::sweep::Settings,
    /// What the sweep wrote, else why it cannot be read.
    state: Result<Option<State>, String>,
    /// The threads with a directory in `<home>/worktrees`.
    on_disk: BTreeSet<String>,
}

impl Homed {
    /// None for an ant with no worktrees directory entry and no state file: nothing to say of it.
    fn of(ant: &Ant) -> Option<Self> {
        let home = ant_home(ant)?;
        let on_disk = listed(&home);
        let state = State::read(&home).map_err(|e| format!("{e:#}"));
        if on_disk.is_empty() && matches!(state, Ok(None)) {
            return None;
        }
        Some(Self {
            name: ant.name.to_string(),
            home,
            cap: ant.worktree_cap,
            sweep: ant.worktree_sweep,
            state,
            on_disk,
        })
    }

    fn worktrees(&self) -> PathBuf {
        self.home.join("worktrees")
    }

    /// What the cached sizes of the worktrees on disk sum to, and how many on disk have none yet.
    fn used(&self) -> (u64, usize) {
        let Ok(Some(state)) = &self.state else { return (0, self.on_disk.len()) };
        let sized = |thread: &String| state.worktrees.iter().find(|(id, _)| id.as_str() == thread)?.1.size_bytes;
        self.on_disk.iter().fold((0, 0), |(bytes, unmeasured), thread| match sized(thread) {
            Some(size) => (bytes.saturating_add(size), unmeasured),
            None => (bytes, unmeasured + 1),
        })
    }

    fn check(&self, now: DateTime<Utc>) -> Check {
        let check = format!("ant {} worktrees", self.name);
        let state = match &self.state {
            Ok(Some(state)) => state,
            Ok(None) => {
                let detail =
                    format!("{} worktrees, not swept yet: the daemon's first sweep measures them", self.on_disk.len());
                return Check::ok(check, detail);
            }
            Err(why) => {
                let fix =
                    "the daemon's next sweep writes it again; remove the file to have it do so at once".to_owned();
                return Check::warn(check, format!("the sweep's state is unread ({why})"), vec![fix]);
            }
        };
        let (used, unmeasured) = self.used();
        let kept = kept(&self.name, state, &self.worktrees(), &self.on_disk);
        let (live, uncertain, unsaved) = Kept::split(kept);
        let over = state.over_cap && used > self.cap;
        let swept =
            state.swept_at.map_or("never swept".to_owned(), |at| format!("swept {} ago", short(since(at, now))));
        let mut detail = format!("{} of {} cap ({swept})", show_size(used), show_size(self.cap));
        if unmeasured > 0 {
            let _ = write!(detail, "; {unmeasured} not measured yet");
        }
        let mut fix = Vec::new();
        if over {
            detail.push_str("; worktrees that are live or hold unsaved work alone take more than the cap");
            fix.push(format!(
                "finish or discard the unsaved worktrees, or raise the cap: ants ant set {} worktree_cap=SIZE (now {})",
                self.name,
                format_size(self.cap)
            ));
        }
        Kept::report(&mut detail, "kept as removing them loses work", &unsaved);
        fix.extend(unsaved.iter().map(Kept::fix));
        Kept::report(&mut detail, "live work", &live);
        fix.extend(live.iter().map(Kept::fix));
        Kept::report(&mut detail, "kept because work could not be determined", &uncertain);
        fix.extend(uncertain.iter().map(Kept::fix));
        if fix.is_empty() { Check::ok(check, detail) } else { Check::warn(check, detail, fix) }
    }
}

/// The names of the directories of `<home>/worktrees`, one listing, none read inside.
fn listed(home: &Path) -> BTreeSet<String> {
    let entries = std::fs::read_dir(home.join("worktrees")).into_iter().flatten().flatten();
    entries.filter(|entry| entry.path().is_dir()).filter_map(|entry| entry.file_name().into_string().ok()).collect()
}

/// A worktree kept for unsaved work, live work or uncertainty.
struct Kept {
    ant: String,
    thread: String,
    task: Option<String>,
    why: String,
    size: Option<u64>,
    path: PathBuf,
}

impl Kept {
    /// Live process work, unavailable process inspection, and work kept for other reasons.
    fn split(entries: Vec<Self>) -> (Vec<Self>, Vec<Self>, Vec<Self>) {
        let (process, unsaved): (Vec<_>, Vec<_>) = entries.into_iter().partition(|entry| entry.process().is_some());
        let (live, uncertain) = process.into_iter().partition(|entry| entry.process() == Some(true));
        (live, uncertain, unsaved)
    }

    /// Whether this is live process work (true) or unavailable process inspection (false), as recorded by the sweep.
    fn process(&self) -> Option<bool> {
        ants_daemon::worktrees::state::process_reason(&self.why)
    }

    fn report(detail: &mut String, label: &str, entries: &[Self]) {
        if !entries.is_empty() {
            let lines: Vec<String> = entries.iter().map(Self::line).collect();
            let _ = write!(detail, "; {label}: {}", lines.join("; "));
        }
    }

    fn line(&self) -> String {
        let task = self.task.as_deref().unwrap_or("no task");
        let size = self.size.map_or_else(|| "size unavailable".to_owned(), show_size);
        format!("thread {} ({task}, {size}): {}", self.thread, self.why)
    }

    fn fix(&self) -> String {
        if self.process() == Some(false) {
            return unavailable_fix(&self.path, cfg!(windows));
        }
        if self.process() == Some(true) {
            return format!(
                "inspect {}; wait for work there to end; the next sweep removes it once nothing is lost",
                self.path.display()
            );
        }
        format!(
            "inspect {}, commit and push or discard what ant {} holds there; the next sweep removes it once nothing is lost",
            self.path.display(),
            self.ant
        )
    }

    fn retired_fix(&self) -> String {
        let path = self.path.display();
        match self.process() {
            Some(true) => format!(
                "inspect {path}; wait for work there to end, then remove the worktree manually with git worktree remove"
            ),
            Some(false) => format!(
                "inspect {path} and check by hand when process listing is unavailable, then remove the worktree manually with git worktree remove"
            ),
            None => format!(
                "inspect {path}, preserve any unsaved work, then remove the worktree manually with git worktree remove"
            ),
        }
    }
}

pub(super) fn unavailable_fix(path: &Path, windows: bool) -> String {
    if windows {
        return format!(
            "inspect {} and check by hand: Windows cannot list process working directories; remove the worktree manually with git worktree remove when nothing is lost",
            path.display()
        );
    }
    format!(
        "inspect {} and restore process listing; the next sweep removes it once no work is running and nothing is lost",
        path.display()
    )
}

/// The worktrees `state` keeps that are still in `worktrees`, as listed by `on_disk`: one the user removed by hand is
/// not reported.
fn kept(ant: &str, state: &State, worktrees: &Path, on_disk: &BTreeSet<String>) -> Vec<Kept> {
    state
        .worktrees
        .iter()
        .filter(|(thread, worktree)| worktree.state == Some(Kind::KeptUnsaved) && on_disk.contains(thread.as_str()))
        .map(|(thread, worktree)| Kept {
            ant: ant.to_owned(),
            thread: thread.to_string(),
            task: worktree.task.as_ref().map(ToString::to_string),
            why: worktree.why.clone().unwrap_or_else(|| "work not saved".to_owned()),
            size: worktree.size_bytes,
            path: worktrees.join(thread.as_str()),
        })
        .collect()
}

/// A warning for each home under `homes` that none of `ants` lives in whose state file keeps worktrees, as a
/// retirement leaves them.
fn check_retired(ants: &[Ant], agents: Option<&Path>) -> Vec<Check> {
    let Some(agents) = agents else {
        return Vec::new();
    };
    let live: Vec<PathBuf> = ants.iter().filter_map(ant_home).collect();
    let mut homes: BTreeMap<String, PathBuf> = BTreeMap::new();
    for entry in std::fs::read_dir(agents).into_iter().flatten().flatten() {
        let path = entry.path();
        let name = entry.file_name().to_string_lossy().into_owned();
        if path.is_dir() && !live.iter().any(|live| super::same_file(live, &path)) {
            homes.insert(name, path);
        }
    }
    homes.into_iter().filter_map(|(name, path)| retired(&name, &path)).collect()
}

fn retired(name: &str, home: &Path) -> Option<Check> {
    let check = format!("retired ant {name} worktrees");
    let state = match State::read(home) {
        Ok(Some(state)) => state,
        Ok(None) => return None,
        Err(e) => {
            let file = home.join(FILE);
            return Some(Check::warn(check, format!("{} is unread: {e:#}", file.display()), Vec::new()));
        }
    };
    let worktrees = home.join("worktrees");
    let kept = kept(name, &state, &worktrees, &listed(home));
    if kept.is_empty() {
        return None;
    }
    let (live, uncertain, unsaved) = Kept::split(kept);
    let mut detail = String::new();
    Kept::report(&mut detail, "kept by its retirement as removing them loses work", &unsaved);
    Kept::report(&mut detail, "live work", &live);
    Kept::report(&mut detail, "kept because work could not be determined", &uncertain);
    let detail = detail.trim_start_matches("; ").to_owned();
    let fixes = unsaved.iter().chain(&live).chain(&uncertain).map(Kept::retired_fix).collect();
    Some(Check::warn(check, detail, fixes))
}

/// What the ants' worktrees take on one file system.
struct Volume<'a> {
    space: Space,
    /// The first worktrees directory on it, naming it.
    at: PathBuf,
    ants: Vec<&'a Homed>,
}

/// One check per file system holding the worktrees of `homes`, read live.
fn check_floors(homes: &[Homed]) -> Vec<Check> {
    let mut volumes: Vec<Volume<'_>> = Vec::new();
    for homed in homes {
        let Ok(space) = disk::space(&homed.worktrees()) else { continue };
        match volumes.iter_mut().find(|v| v.space.volume == space.volume) {
            Some(volume) => volume.ants.push(homed),
            None => volumes.push(Volume { space, at: homed.worktrees(), ants: vec![homed] }),
        }
    }
    let many = volumes.len() > 1;
    volumes.iter().map(|volume| floor(volume, many)).collect()
}

fn floor(volume: &Volume<'_>, named: bool) -> Check {
    let check =
        if named { format!("worktree disk floor ({})", volume.at.display()) } else { "worktree disk floor".to_owned() };
    let taken: u64 = volume.ants.iter().map(|homed| homed.used().0).fold(0, u64::saturating_add);
    let ants: Vec<&str> = volume.ants.iter().map(|homed| homed.name.as_str()).collect();
    // The daemon holds the strictest floor of the ants on the file system.
    let settings = volume
        .ants
        .iter()
        .map(|homed| homed.sweep)
        .reduce(ants_daemon::worktrees::sweep::Settings::strictest)
        .unwrap_or_default();
    floor_status(check, &volume.space, settings.floor(), &ants, taken)
}

/// The floor in words: its share, and its size when set.
fn floor_text(floor: Floor) -> String {
    match floor.bytes {
        Some(bytes) => format!("{}% or {}, whichever is more,", floor.percent, show_size(bytes)),
        None => format!("{}%", floor.percent),
    }
}

/// The check of one file system's `space` against `floor`, which the worktrees of `ants` take `taken` bytes of.
pub(super) fn floor_status(check: String, space: &Space, floor: Floor, ants: &[&str], taken: u64) -> Check {
    let share = format!(
        "{}% free ({} of {}); the worktrees of {} take {} by the last sweeps",
        space.free_percent(),
        show_size(space.free),
        show_size(space.total),
        ants.join(", "),
        show_size(taken),
    );
    if space.total > 0 && floor.bytes.is_some_and(|bytes| bytes >= space.total) {
        return Check::warn(
            check,
            format!(
                "{share}; floor {} is at least the disk's size and can never hold",
                floor_text(floor).trim_end_matches(',')
            ),
            vec!["lower [worktree_sweep] disk_floor below the disk's size".to_owned()],
        );
    }
    if !floor.breached(space) {
        return Check::ok(check, format!("{share}; floor {}", floor_text(floor).trim_end_matches(',')));
    }
    let detail = format!(
        "{share}, under the {} the daemon keeps by deleting idle build outputs and removing worktrees with nothing to \
         lose",
        floor_text(floor)
    );
    let fix = "free disk space: the sweep deletes the idle target/ of worktrees and removes what loses nothing, idlest \
               first, and stops at worktrees that are live or hold unsaved work, which the `worktrees` checks of the ants \
               name; [worktree_sweep] disk_floor_percent and disk_floor set the floor";
    Check::warn(check, detail, vec![fix.to_owned()])
}
