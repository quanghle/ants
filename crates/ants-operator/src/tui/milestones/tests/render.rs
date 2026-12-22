//! What each pane of the milestones' view draws of the fixtures: the list with each board's focus and combined
//! progress, a milestone with its release targets and counts, a board with its owner, focus, candidate, readiness,
//! local progress, task rows and removals, a task with its readiness, hold, blockers, dependencies, reviews and why;
//! every pane at 40, 80 and 160 columns, no line past the width.

use unicode_width::UnicodeWidthStr as _;

use super::*;

fn board(milestone: &str, board: &str) -> Pane {
    Pane::Board(id(milestone), board.parse().unwrap())
}

fn assert_shows(text: &str, lines: &[&str]) {
    for line in lines {
        assert!(text.contains(line), "no {line:?} in:\n{text}");
    }
}

#[test]
fn every_pane_of_every_fixture_draws_within_the_width() {
    let handed = handed();
    let panes = panes(&handed);
    assert!(panes.len() > 10, "the list, 2 milestones, their boards and tasks: {panes:?}");
    for pane in &panes {
        let m = showing(handed.clone());
        let page = opened(pane.clone());
        let rows = rows(&handed, pane);
        let height = u16::try_from(rows.len() + 2).unwrap();
        for width in [40, 80, 160] {
            let shown = rendered(width, height, |f| page.draw(f, f.area(), &m, true));
            for (line, row) in shown.lines().skip(1).zip(&rows) {
                assert!(line.width() <= usize::from(width), "{pane:?} at {width}: {line:?}");
                let full = row.line.width();
                if full > usize::from(width) - 2 {
                    assert!(
                        line.trim_end_matches('│').trim_end().ends_with('…'),
                        "{pane:?} at {width}: cut without …: {line:?}"
                    );
                }
            }
        }
    }
}

#[test]
fn the_list_shows_each_boards_focus_and_each_milestones_progress_and_boards() {
    let text = text(&handed(), &Pane::List);
    assert_shows(
        &text,
        &[
            "  ants: ms-k4p (Sign-up on the host), spillover off, backlog off",
            "  web: ms-msg (Messages first), spillover off, backlog off",
            "ms-k4p [release_candidate] Sign-up on the host · owner board ants · release path · frozen 2026-12-14 16:00Z",
            "  overall: not ready (boards ants, hub); 13 of 22 done, 6 open",
            "  ants: accepted, owner ganondorf, release 0.9.0, focused; 7 of 10 done, 3 open; not ready: 1 blocker(s) \
             open; candidate 0.9.0-rc.1 not signed off",
            "  web: accepted, owner mipha, pending (focused on ms-msg); 2 of 6 done, 1 open; ready",
            "ms-msg [active] Messages first · owner board web",
            "2 of 2 milestones, as of 2026-12-15 18:00Z",
        ],
    );
}

#[test]
fn a_milestone_shows_its_phase_release_targets_combined_progress_and_boards() {
    let text = text(&handed(), &Pane::Milestone(id("ms-k4p")));
    assert_shows(
        &text,
        &[
            "ms-k4p [release_candidate] Sign-up on the host",
            "  as of 2026-12-15 18:00Z (record 412), tasks not closed",
            "  overall: not ready (boards ants, hub); 13 of 22 done, 6 open",
            "  scope: 20 committed at activation, 2 added after; 13 done (12 of the original), 1 failed, 6 open",
            "  left the scope: 1 removed and 1 carried over of the original, 0 removed and 0 carried over of those added",
            "  blockers: 4 of 6 done, 0 failed, 2 waiting on reviews or a result not landed; 2 review(s) pending",
            "  release targets: ants 0.9.0 (candidate 0.9.0-rc.1 at 8318695e49b19c6230e6db515f89415061cab135); hub 1.4.0 \
             (https://anthub.quangle.net/quang/anthub branch main, tip not resolved); web none",
            "  hub: accepted, owner daruk, release 1.4.0, focused; 4 of 6 done, 2 open; not ready: 1 blocker(s) open; no \
             candidate recorded",
        ],
    );
    let opened: Vec<Pane> = rows(&handed(), &Pane::Milestone(id("ms-k4p"))).into_iter().filter_map(|r| r.to).collect();
    assert_eq!(opened, vec![board("ms-k4p", "ants"), board("ms-k4p", "hub"), board("ms-k4p", "web")]);
}

#[test]
fn a_board_shows_owner_focus_candidate_readiness_progress_tasks_and_removals() {
    let ants = text(&handed(), &board("ms-k4p", "ants"));
    assert_shows(
        &ants,
        &[
            "board ants in ms-k4p: accepted",
            "  owner: ganondorf",
            "  release version: 0.9.0",
            "  target: candidate 0.9.0-rc.1 at 8318695e49b19c6230e6db515f89415061cab135",
            "  focus: focused, spillover off, backlog off",
            "  candidate: 0.9.0-rc.1 at 8318695e49b19c6230e6db515f89415061cab135: verified, not signed off",
            "  readiness: not ready: 1 blocker(s) open; candidate 0.9.0-rc.1 not signed off",
            "  scope: 9 committed at activation, 1 added after; 7 done (7 of the original), 0 failed, 3 open",
            "  tasks: 3 of 3 tasks not closed",
            "    ants-a1 [waiting] P1 ganondorf-wire (blocker): Publish accounts directory records in ants-proto",
            "      result not landed: https://anthub.quangle.net/quang/ants#201",
            "      review ants-a1.1 [open] rauru: Review accounts directory records",
            "    bug ants-a2 [open] P1 ganondorf-cli (added): Fix hosted login pairing redirect on empty state",
            "      due: in the focus's scope",
            "      held: frozen: milestone ms-k4p (Sign-up on the host) is in release_candidate",
        ],
    );
    let web = text(&handed(), &board("ms-k4p", "web"));
    assert_shows(
        &web,
        &[
            "  owner: mipha",
            "  release version: none",
            "  target: https://anthub.quangle.net/quang/ants-web branch main, tip 74e7ebab74e7ebab74e7ebab74e7ebab74e7ebab \
             as of 2026-12-15 17:55Z",
            "  focus: pending (focused on ms-msg), spillover off, backlog off",
            "  candidate: none",
            "  readiness: ready",
            "      waits on hub-h2 [open]",
            "      blocked by hub-h2 [open]",
            "  removals: 1",
            "    web-w2 removed by mipha at 2026-12-14 15:00Z: message search moved to ms-msg",
        ],
    );
}

#[test]
fn a_task_shows_its_readiness_hold_prerequisites_dependencies_reviews_and_why() {
    let handed = handed();
    let w4 = text(&handed, &Pane::Task(id("ms-k4p"), "web".parse().unwrap(), task("web-w4")));
    assert_shows(
        &w4,
        &[
            "web-w4 [open] P2 mipha-host: Show sign-up pairing state",
            "  assignee: mipha-host",
            "  commitment: original commitment",
            "  freeze exception: none",
            "  held: frozen: milestone ms-k4p (Sign-up on the host) is in release_candidate",
            "  waits on hub-h2 [open]",
            "  blocked by hub-h2 [open]",
            "  review: none pending",
            "  why: not ready, as of 2026-12-14 18:00Z",
            "    blocked by hub-h2 [open]",
        ],
    );
    let a1 = text(&handed, &Pane::Task(id("ms-k4p"), "ants".parse().unwrap(), task("ants-a1")));
    assert_shows(
        &a1,
        &[
            "  commitment: original commitment, a blocker",
            "  due: not ranked: live, closed or not ready",
            "  result not landed: https://anthub.quangle.net/quang/ants#201",
            "  review ants-a1.1 [open] rauru: Review accounts directory records",
            "  dependencies: none",
            "  why: not read",
        ],
    );
}

#[test]
fn a_completed_milestone_shows_its_removal_watch_and_late_merges() {
    let text = text(&handed(), &Pane::Milestone(id("ms-r7q")));
    assert_shows(
        &text,
        &[
            "ms-r7q [complete] Sign-in hardening",
            "  overall: ready;",
            "  removal watch: 1 disarm(s) pending, 2 late merge warning(s)",
            "  post-completion exposure: a removed task's pull request landed after completion",
            "  late merge: ",
        ],
    );
}
