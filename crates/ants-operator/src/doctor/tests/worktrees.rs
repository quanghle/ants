//! Tests of the checks of worktrees: an ant's disk use against its cap, the worktrees kept for unsaved work with what is
//! lost, those kept by a retirement, and the machine's free disk against the floor, all read from what the sweep wrote.

use ants_daemon::worktrees::state::{Kind, State, Worktree};
use chrono::{TimeDelta, Utc};

use ants_daemon::worktrees::disk::{Floor, Space};

use super::super::worktrees::{check_worktrees, floor_status};
use super::*;

const THREAD: &str = "01a25e3c-1c42-77dc-abdb-a3255a0891ce";
const OTHER: &str = "01a25e3c-1c42-77dc-abdb-a3255a0891cf";

/// A user home in a scratch directory with ant `name` in the default home, its worktree directories `threads` made.
fn machine(name: &str, threads: &[&str]) -> (PathBuf, Ant, PathBuf) {
    let dir = ants_test_support::scratch_dir("doctor-worktrees");
    let home = ants_daemon::config::default_home(&dir, name);
    let mut ant = Ant::new(name.parse().unwrap(), dir.join("work"));
    ant.home = Some(home.clone());
    for thread in threads {
        std::fs::create_dir_all(home.join("worktrees").join(thread)).unwrap();
    }
    (dir, ant, home)
}

fn save(home: &Path, state: &State) {
    std::fs::create_dir_all(home).unwrap();
    std::fs::write(home.join("worktrees.json"), serde_json::to_vec(state).unwrap()).unwrap();
}

fn worktree(kind: Kind, size: u64, task: Option<&str>, why: Option<&str>) -> Worktree {
    Worktree {
        task: task.map(|t| t.parse().unwrap()),
        task_checked: true,
        size_bytes: Some(size),
        state: Some(kind),
        why: why.map(str::to_owned),
        ..Worktree::default()
    }
}

fn state(swept: TimeDelta, worktrees: Vec<(&str, Worktree)>) -> State {
    let total = worktrees.iter().filter_map(|(_, w)| w.size_bytes).sum();
    State {
        swept_at: Some(Utc::now() - swept),
        cap_bytes: 100 << 30,
        total_bytes: total,
        worktrees: worktrees.into_iter().map(|(t, w)| (t.parse().unwrap(), w)).collect(),
        ..State::default()
    }
}

fn checks(ant: &Ant, user: &Path) -> Vec<Check> {
    check_worktrees(std::slice::from_ref(ant), Some(&ants_daemon::config::Dirs::default_in(user).homes), Utc::now())
}

fn named<'a>(checks: &'a [Check], name: &str) -> &'a Check {
    checks.iter().find(|c| c.check == name).unwrap_or_else(|| panic!("no check {name} in {checks:#?}"))
}

/// An ant with no worktrees, as one with worktrees off or no thread yet, has no check but the disk's.
#[test]
fn an_ant_without_worktrees_has_nothing_to_say() {
    let (user, ant, _) = machine("dev-a", &[]);
    assert_eq!(checks(&ant, &user), []);
    ants_test_support::remove_scratch(&user);
}

#[test]
fn reclaimed_scratch_targets_are_reported_once_without_changing_worktree_checks() {
    let (user, ant, home) = machine("dev-a", &[THREAD]);
    let target = user.join("scratch/checkout-12345678");
    let mut written = state(TimeDelta::minutes(5), vec![(THREAD, worktree(Kind::Idle, 3 << 30, None, None))]);
    written.scratch_targets.insert(target.clone(), Utc::now());
    save(&home, &written);
    let found = checks(&ant, &user);
    let check = named(&found, "worktree scratch targets");
    assert_eq!(check.status, Status::Ok);
    assert!(check.detail.contains(target.to_str().unwrap()), "{check}");
    assert_eq!(named(&found, "ant dev-a worktrees").status, Status::Ok);
    ants_test_support::remove_scratch(&user);
}

/// The disk the worktrees on disk take is the cached sizes summed, against the cap the config now says, and a worktree
/// the sweep did not measure yet is counted as such.
#[test]
fn disk_use_is_reported_against_the_cap_from_the_cached_sizes() {
    let (user, mut ant, home) = machine("dev-a", &[THREAD, OTHER]);
    save(&home, &state(TimeDelta::minutes(5), vec![(THREAD, worktree(Kind::Idle, 3 << 30, None, None))]));
    ant.worktree_cap = 10 << 30;
    let found = checks(&ant, &user);
    let check = named(&found, "ant dev-a worktrees");
    assert_eq!(check.status, Status::Ok, "{check}");
    assert_eq!(check.detail, "3.0 GB of 10.0 GB cap (swept 5m ago); 1 not measured yet");
    named(&found, "worktree disk floor");
    ants_test_support::remove_scratch(&user);
}

/// A worktree kept as removing it loses work warns with its thread, task, what is lost and the disk it takes, and the
/// path to look at; one the user removed by hand since is not reported.
#[test]
fn a_worktree_kept_for_unsaved_work_is_named_with_what_would_be_lost() {
    let (user, ant, home) = machine("dev-a", &[THREAD]);
    let why = "2 modified files, 1 untracked file; 1 commit on ants/dev-a/x not on a remote";
    save(
        &home,
        &state(
            TimeDelta::hours(2),
            vec![
                (THREAD, worktree(Kind::KeptUnsaved, 3_200_000_000, Some("ants-vd4.1"), Some(why))),
                (OTHER, worktree(Kind::KeptUnsaved, 1 << 30, None, Some("gone by hand"))),
            ],
        ),
    );
    let found = checks(&ant, &user);
    let check = named(&found, "ant dev-a worktrees");
    assert_eq!(check.status, Status::Warn, "{check}");
    assert!(check.detail.starts_with("3.0 GB of 100.0 GB cap (swept 2h ago); kept as removing them loses work: "));
    assert!(check.detail.ends_with(&format!("thread {THREAD} (ants-vd4.1, 3.0 GB): {why}")), "{}", check.detail);
    assert!(!check.detail.contains(OTHER), "{}", check.detail);
    assert_eq!(check.fix.len(), 1);
    assert!(check.fix[0].contains(&home.join("worktrees").join(THREAD).display().to_string()), "{}", check.fix[0]);
    ants_test_support::remove_scratch(&user);
}

/// A thread with no task is said to have none.
#[test]
fn a_kept_worktree_of_no_task_says_so() {
    let (user, ant, home) = machine("dev-a", &[THREAD]);
    save(
        &home,
        &state(
            TimeDelta::minutes(1),
            vec![(THREAD, worktree(Kind::KeptUnsaved, 2048, None, Some("1 untracked file")))],
        ),
    );
    let found = checks(&ant, &user);
    let check = named(&found, "ant dev-a worktrees");
    assert!(
        check.detail.ends_with(&format!("thread {THREAD} (no task, 2.0 KB): 1 untracked file")),
        "{}",
        check.detail
    );
    ants_test_support::remove_scratch(&user);
}

#[test]
fn a_checkout_kept_for_a_detached_process_says_why_and_to_wait() {
    let (user, ant, home) = machine("dev-a", &[THREAD]);
    let why = "process 123 is working in the checkout";
    save(&home, &state(TimeDelta::minutes(1), vec![(THREAD, worktree(Kind::KeptUnsaved, 2048, None, Some(why)))]));
    let found = checks(&ant, &user);
    let check = named(&found, "ant dev-a worktrees");
    assert!(check.detail.contains(why), "{}", check.detail);
    assert!(check.detail.contains("live work") && !check.detail.contains("loses work"), "{}", check.detail);
    assert!(check.fix[0].contains("wait for work there to end"), "{}", check.fix[0]);
    ants_test_support::remove_scratch(&user);
}

#[test]
fn unavailable_process_inspection_is_reported_without_calling_it_unsaved() {
    let (user, ant, home) = machine("dev-a", &[THREAD]);
    let why = "could not check processes working in the checkout: access denied";
    save(&home, &state(TimeDelta::minutes(1), vec![(THREAD, worktree(Kind::KeptUnsaved, 2048, None, Some(why)))]));
    let found = checks(&ant, &user);
    let check = named(&found, "ant dev-a worktrees");
    assert!(check.detail.contains(why) && !check.detail.contains("loses work"), "{}", check.detail);
    if cfg!(windows) {
        assert!(check.fix[0].contains("Windows cannot list process working directories"), "{}", check.fix[0]);
        assert!(check.fix[0].contains("git worktree remove"), "{}", check.fix[0]);
    } else {
        assert!(check.fix[0].contains("restore process listing"), "{}", check.fix[0]);
    }
    ants_test_support::remove_scratch(&user);
}

#[test]
fn windows_unavailable_process_inspection_has_a_manual_fix() {
    let (user, _, home) = machine("dev-a", &[THREAD]);
    let path = home.join("worktrees").join(THREAD);
    let fix = super::super::worktrees::unavailable_fix(&path, true);
    assert!(fix.contains(&path.display().to_string()), "{fix}");
    assert!(fix.contains("Windows cannot list process working directories"), "{fix}");
    assert!(fix.contains("git worktree remove"), "{fix}");
    assert!(!fix.contains("next sweep"), "{fix}");
    assert!(super::super::worktrees::unavailable_fix(&path, false).contains("restore process listing"));
    ants_test_support::remove_scratch(&user);
}

#[test]
fn unavailable_harness_process_inspection_uses_the_same_reason_without_matching_unrelated_prose() {
    let (user, ant, home) = machine("dev-a", &[THREAD, OTHER]);
    let unavailable =
        "could not check processes working in the checkout: its ant's harness processes could not be asked";
    let unrelated = "could not list processes in the worktree: old prose";
    save(
        &home,
        &state(
            TimeDelta::minutes(1),
            vec![
                (THREAD, worktree(Kind::KeptUnsaved, 2048, None, Some(unavailable))),
                (OTHER, worktree(Kind::KeptUnsaved, 2048, None, Some(unrelated))),
            ],
        ),
    );
    let found = checks(&ant, &user);
    let check = named(&found, "ant dev-a worktrees");
    assert!(check.detail.contains("kept because work could not be determined"), "{}", check.detail);
    assert!(check.detail.contains("kept as removing them loses work"), "{}", check.detail);
    if cfg!(windows) {
        assert!(check.fix.iter().any(|fix| fix.contains("git worktree remove")), "{:?}", check.fix);
    } else {
        assert!(check.fix.iter().any(|fix| fix.contains("restore process listing")), "{:?}", check.fix);
    }
    assert!(check.fix.iter().any(|fix| fix.contains("commit and push")), "{:?}", check.fix);
    ants_test_support::remove_scratch(&user);
}

/// What is live or unsaved and over the cap warns, until the cap is raised above it.
#[test]
fn worktrees_that_cannot_go_passing_the_cap_warn_until_it_is_raised() {
    let (user, mut ant, home) = machine("dev-a", &[THREAD]);
    let mut over =
        state(TimeDelta::minutes(1), vec![(THREAD, worktree(Kind::Live, 6 << 30, Some("ants-vd4.2"), None))]);
    over.over_cap = true;
    save(&home, &over);
    ant.worktree_cap = 5 << 30;
    let found = checks(&ant, &user);
    let check = named(&found, "ant dev-a worktrees");
    assert_eq!(check.status, Status::Warn, "{check}");
    assert!(check.detail.contains("alone take more than the cap"), "{}", check.detail);
    assert!(check.fix[0].contains("ants ant set dev-a worktree_cap=SIZE (now 5GB)"), "{}", check.fix[0]);
    ant.worktree_cap = 8 << 30;
    let found = checks(&ant, &user);
    assert_eq!(named(&found, "ant dev-a worktrees").status, Status::Ok);
    ants_test_support::remove_scratch(&user);
}

/// A state file that cannot be read warns and says what makes it be written again; worktrees without one are not an
/// error.
#[test]
fn an_unread_state_file_warns_and_worktrees_not_swept_yet_pass() {
    let (user, ant, home) = machine("dev-a", &[THREAD]);
    let found = checks(&ant, &user);
    let check = named(&found, "ant dev-a worktrees");
    assert_eq!(check.status, Status::Ok, "{check}");
    assert!(check.detail.contains("1 worktrees, not swept yet"), "{}", check.detail);
    std::fs::write(home.join("worktrees.json"), "not json").unwrap();
    let found = checks(&ant, &user);
    let check = named(&found, "ant dev-a worktrees");
    assert_eq!(check.status, Status::Warn, "{check}");
    assert!(check.detail.starts_with("the sweep's state is unread"), "{}", check.detail);
    ants_test_support::remove_scratch(&user);
}

/// A home no `[[ant]]` lives in, as a retirement leaves it, is named while it keeps worktrees with unsaved work, and not
/// once they are gone.
#[test]
fn the_home_of_a_retired_ant_keeping_unsaved_worktrees_warns() {
    let (user, ant, _) = machine("dev-a", &[]);
    let retired = ants_daemon::config::default_home(&user, "old-ant");
    std::fs::create_dir_all(retired.join("worktrees").join(THREAD)).unwrap();
    save(
        &retired,
        &state(
            TimeDelta::days(1),
            vec![(THREAD, worktree(Kind::KeptUnsaved, 1 << 20, Some("ants-vd4.4"), Some("1 modified file")))],
        ),
    );
    let other = user.join("second");
    let second = other.join("second-old");
    std::fs::create_dir_all(second.join("worktrees").join(THREAD)).unwrap();
    std::fs::copy(retired.join("worktrees.json"), second.join("worktrees.json")).unwrap();
    let selected = check_worktrees(&[], Some(&other), Utc::now());
    assert_eq!(selected.len(), 1);
    assert_eq!(selected[0].check, "retired ant second-old worktrees");
    assert!(selected[0].fix[0].contains("preserve any unsaved work"));
    assert!(selected[0].fix[0].contains("git worktree remove"));
    assert!(!selected[0].fix[0].contains("sweep"));
    let quiet = ants_daemon::config::default_home(&user, "no-state");
    std::fs::create_dir_all(quiet.join("worktrees").join(THREAD)).unwrap();
    let found = checks(&ant, &user);
    let check = named(&found, "retired ant old-ant worktrees");
    assert_eq!(check.status, Status::Warn, "{check}");
    assert!(
        check.detail.ends_with(&format!("thread {THREAD} (ants-vd4.4, 1.0 MB): 1 modified file")),
        "{}",
        check.detail
    );
    assert!(check.fix[0].contains(&retired.join("worktrees").join(THREAD).display().to_string()));
    assert_eq!(found.iter().filter(|c| c.check.starts_with("retired ant")).count(), 1, "{found:#?}");
    std::fs::remove_dir_all(retired.join("worktrees")).unwrap();
    assert_eq!(checks(&ant, &user), []);
    ants_test_support::remove_scratch(&user);
}

#[test]
fn a_retired_home_distinguishes_live_work_and_unavailable_process_listing_from_unsaved_work() {
    let (user, ant, _) = machine("dev-a", &[]);
    let retired = ants_daemon::config::default_home(&user, "old-ant");
    let threads = [THREAD, OTHER, "01a25e3c-1c42-77dc-abdb-a3255a0891d0"];
    for thread in threads {
        std::fs::create_dir_all(retired.join("worktrees").join(thread)).unwrap();
    }
    save(
        &retired,
        &state(
            TimeDelta::days(1),
            vec![
                (THREAD, worktree(Kind::KeptUnsaved, 2048, None, Some("process 123 is working in the checkout"))),
                (
                    OTHER,
                    worktree(
                        Kind::KeptUnsaved,
                        2048,
                        None,
                        Some("could not check processes working in the checkout: access denied"),
                    ),
                ),
                (threads[2], worktree(Kind::KeptUnsaved, 2048, None, Some("1 modified file"))),
            ],
        ),
    );
    let found = checks(&ant, &user);
    let check = named(&found, "retired ant old-ant worktrees");
    assert_eq!(check.status, Status::Warn, "{check}");
    assert!(check.detail.contains("live work"), "{}", check.detail);
    assert!(check.detail.contains("kept because work could not be determined"), "{}", check.detail);
    assert!(check.detail.contains("kept by its retirement as removing them loses work"), "{}", check.detail);
    assert!(check.detail.contains("process 123") && check.detail.contains("access denied"), "{}", check.detail);
    assert_eq!(check.fix.len(), 3);
    let fix = |thread| {
        let path = retired.join("worktrees").join(thread).display().to_string();
        check.fix.iter().find(|fix| fix.contains(&path)).unwrap()
    };
    assert!(fix(THREAD).contains("wait for work there to end"), "{}", fix(THREAD));
    assert!(fix(OTHER).contains("check by hand"), "{}", fix(OTHER));
    for thread in [THREAD, OTHER] {
        assert!(fix(thread).contains("git worktree remove"), "{}", fix(thread));
        assert!(!fix(thread).contains("sweep"), "{}", fix(thread));
        assert!(!fix(thread).contains("preserve any unsaved work"), "{}", fix(thread));
    }
    assert!(fix(threads[2]).contains("preserve any unsaved work"), "{}", fix(threads[2]));
    ants_test_support::remove_scratch(&user);
}

#[test]
fn a_retired_home_with_only_process_reasons_does_not_report_unsaved_git_work() {
    let (user, ant, _) = machine("dev-a", &[]);
    let retired = ants_daemon::config::default_home(&user, "old-ant");
    for thread in [THREAD, OTHER] {
        std::fs::create_dir_all(retired.join("worktrees").join(thread)).unwrap();
    }
    save(
        &retired,
        &state(
            TimeDelta::days(1),
            vec![
                (THREAD, worktree(Kind::KeptUnsaved, 2048, None, Some("process 123 is working in the checkout"))),
                (
                    OTHER,
                    worktree(
                        Kind::KeptUnsaved,
                        2048,
                        None,
                        Some("could not check processes working in the checkout: access denied"),
                    ),
                ),
            ],
        ),
    );
    let found = checks(&ant, &user);
    let check = named(&found, "retired ant old-ant worktrees");
    assert!(!check.detail.contains("loses work"), "{}", check.detail);
    assert!(check.detail.contains("live work"), "{}", check.detail);
    assert!(check.detail.contains("kept because work could not be determined"), "{}", check.detail);
    assert_eq!(check.fix.len(), 2);
    assert!(check.fix.iter().all(|fix| !fix.contains("preserve any unsaved work")), "{:?}", check.fix);
    ants_test_support::remove_scratch(&user);
}

#[test]
fn a_reused_name_does_not_hide_a_retired_home_with_unmeasured_work() {
    let (user, mut ant, retired) = machine("dev-a", &[THREAD]);
    let mut entry = worktree(Kind::KeptUnsaved, 0, Some("ants-vd4.4"), Some("1 modified file"));
    entry.size_bytes = None;
    save(&retired, &state(TimeDelta::days(1), vec![(THREAD, entry)]));
    let active = user.join("other");
    std::fs::create_dir_all(active.join("worktrees").join(THREAD)).unwrap();
    save(
        &active,
        &state(
            TimeDelta::minutes(1),
            vec![(THREAD, worktree(Kind::KeptUnsaved, 2048, None, Some("1 untracked file")))],
        ),
    );
    ant.home = Some(active.clone());

    let found = checks(&ant, &user);
    let old = named(&found, "retired ant dev-a worktrees");
    assert_eq!(old.status, Status::Warn);
    assert!(old.detail.contains(&format!("thread {THREAD} (ants-vd4.4, size unavailable): 1 modified file")));
    assert!(old.fix[0].contains(retired.to_str().unwrap()));
    let current = named(&found, "ant dev-a worktrees");
    assert!(current.detail.contains("no task, 2.0 KB"));
    assert!(current.fix[0].contains(active.to_str().unwrap()));
    ants_test_support::remove_scratch(&user);
}

/// The listed ant's own home is not a retired one.
#[test]
fn an_ants_own_home_is_not_taken_for_a_retired_one() {
    let (user, ant, home) = machine("dev-a", &[THREAD]);
    save(
        &home,
        &state(TimeDelta::minutes(1), vec![(THREAD, worktree(Kind::KeptUnsaved, 10, None, Some("1 modified file")))]),
    );
    let found = checks(&ant, &user);
    assert_eq!(found.iter().filter(|c| c.check.starts_with("retired ant")).count(), 0, "{found:#?}");
    ants_test_support::remove_scratch(&user);
}

const SHARE: Floor = Floor { percent: 15, bytes: None };

/// Under 15% free the disk warns, by the share rounded down and by exact comparison, and says what the worktrees of the
/// ants on it take.
#[test]
fn a_disk_under_the_floor_warns_and_at_it_passes() {
    let space = |free| Space { volume: "1".to_owned(), total: 1000 << 30, free };
    let at = floor_status("worktree disk floor".to_owned(), &space(150 << 30), SHARE, &["dev-a", "dev-b"], 14 << 30);
    assert_eq!(at.status, Status::Ok, "{at}");
    assert_eq!(
        at.detail,
        "15% free (150.0 GB of 1000.0 GB); the worktrees of dev-a, dev-b take 14.0 GB by the last sweeps; floor 15%"
    );
    let under = floor_status("worktree disk floor".to_owned(), &space((150 << 30) - 1), SHARE, &["dev-a"], 1 << 30);
    assert_eq!(under.status, Status::Warn, "{under}");
    assert!(under.detail.starts_with("14% free"), "{}", under.detail);
    let keeps =
        "under the 15% the daemon keeps by deleting idle build outputs and removing worktrees with nothing to lose";
    assert!(under.detail.ends_with(keeps), "{}", under.detail);
    assert!(under.fix[0].contains("idlest first"), "{}", under.fix[0]);
}

/// A floor set as a size warns below it even with the share free, and the detail names the floor in effect.
#[test]
fn a_disk_under_a_size_floor_warns_though_its_share_is_free() {
    let floor = Floor { percent: 15, bytes: Some(50 << 30) };
    let space = |free| Space { volume: "1".to_owned(), total: 200 << 30, free };
    let under = floor_status("worktree disk floor".to_owned(), &space(40 << 30), floor, &["dev-a"], 1 << 30);
    assert_eq!(under.status, Status::Warn, "{under}");
    assert!(under.detail.starts_with("20% free"), "{}", under.detail);
    assert!(under.detail.contains("under the 15% or 50.0 GB, whichever is more, the daemon keeps"), "{}", under.detail);
    let at = floor_status("worktree disk floor".to_owned(), &space(50 << 30), floor, &["dev-a"], 1 << 30);
    assert_eq!(at.status, Status::Ok, "{at}");
    assert!(at.detail.ends_with("; floor 15% or 50.0 GB, whichever is more"), "{}", at.detail);
}

#[test]
fn a_size_floor_at_or_above_the_disk_size_warns_that_it_can_never_hold() {
    for bytes in [100, 101] {
        let floor = Floor { percent: 15, bytes: Some(bytes) };
        let space = Space { volume: "1".to_owned(), total: 100, free: 100 };
        let found = floor_status("worktree disk floor".to_owned(), &space, floor, &["dev-a"], 0);
        assert_eq!(found.status, Status::Warn, "{found}");
        assert!(found.detail.contains("can never hold"), "{}", found.detail);
        assert!(found.fix[0].contains("lower [worktree_sweep] disk_floor"), "{}", found.fix[0]);
    }
}
