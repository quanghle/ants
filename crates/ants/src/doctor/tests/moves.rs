//! Tests of the checks of moves of ants between machines: stuck ones, the ants held from being served here, and
//! the homes left here.

use ants_proto::{AdminOp, AdminOrder, MoveRecord, MoveStep, Uuid};

use super::super::moves::{held, left_homes, stuck};
use super::*;
use crate::admin::orders::moves::merged;

/// The record on `machine` of a move of dev-a from m1 to m2, at `step`.
fn record(order: &AdminOrder, machine: &str, step: MoveStep) -> MoveRecord {
    MoveRecord { step, ..MoveRecord::new(order.clone(), machine.parse().unwrap()) }
}

fn order() -> AdminOrder {
    let (m1, m2) = ("m1".parse().unwrap(), "m2".parse().unwrap());
    let op = AdminOp::Move { to: m2, settings: Default::default(), check: false, ignore_missing: false };
    AdminOrder::new("alice".parse().unwrap(), m1, "dev-a".parse().unwrap(), op, "")
}

/// A move is stuck once neither machine got further with it for 10 minutes, told with each machine's step and error.
#[test]
fn a_move_neither_machine_gets_further_with_warns() {
    let order = order();
    let mut source = record(&order, "m1", MoveStep::Finishing);
    source.error = Some("no signer answered".to_owned());
    let target = record(&order, "m2", MoveStep::Done);
    let (now, minutes) = (target.updated_at, chrono::TimeDelta::minutes);
    source.updated_at = now - minutes(30);
    let moves = merged(vec![source, target.clone()]);
    let going = stuck(&moves, now + minutes(9));
    assert_eq!(going.status, Status::Ok, "m2 got further 9m ago: {going}");
    let warned = stuck(&moves, now + minutes(10));
    assert_eq!(warned.status, Status::Warn);
    assert_eq!(warned.detail, "got no further: dev-a from m1 (finishing) to m2 (done) for 10m; m1: no signer answered");
    let ended = merged(vec![record(&order, "m1", MoveStep::Done), target]);
    assert_eq!(stuck(&ended, now + minutes(60)).status, Status::Ok);
}

/// An ant marked as leaving is served by no daemon: a warning unless this machine's record of the move is under way.
#[test]
fn an_ant_marked_as_leaving_on_a_move_that_ended_warns() {
    let dir = ants_test_support::scratch_dir("doctor-leaving");
    let home = ants_daemon::config::default_home(&dir, "dev-a");
    std::fs::create_dir_all(&home).unwrap();
    let order = order();
    let ants = [Ant::new("dev-a".parse().unwrap(), dir.clone())];
    let held = |machine, step| held(&[record(&order, machine, step)], &ants, &"m1".parse().unwrap(), Some(&dir));
    assert_eq!(held("m1", MoveStep::Done), [], "no marker");
    std::fs::write(home.join("leaving"), order.id.to_string()).unwrap();
    assert_eq!(held("m1", MoveStep::Finishing), []);
    for warned in [held("m1", MoveStep::Failed), held("m2", MoveStep::Finishing)] {
        assert_eq!(warned[0].status, Status::Warn, "{warned:?}");
        assert!(warned[0].detail.starts_with("dev-a is not served"), "{warned:?}");
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The homes left are those this machine's records name and those named as a move leaves them beside the ants' homes.
#[test]
fn the_homes_moves_left_here_are_listed() {
    let dir = ants_test_support::scratch_dir("doctor-moved-homes");
    let agents = dir.join(".ants").join("agents");
    let (beside, elsewhere) = (agents.join(format!("dev-a.moved-{}", Uuid::now_v7())), dir.join("elsewhere"));
    for home in [&beside, &elsewhere, &agents.join("dev-b"), &agents.join("dev-c.moved-away")] {
        std::fs::create_dir_all(home).unwrap();
    }
    let order = order();
    let left = |machine: &str, home: &Path| MoveRecord {
        left_home: Some(home.to_owned()),
        ..record(&order, machine, MoveStep::Done)
    };
    let here = "m1".parse().unwrap();
    let records = [left("m1", &elsewhere), left("m1", &dir.join("removed")), left("m2", &dir)];
    let check = left_homes(&records, &[], &here, Some(&dir)).unwrap();
    assert_eq!(check.status, Status::Ok);
    let listed = check.detail.split_once(": ").unwrap().1;
    assert_eq!(listed, format!("{}, {}", beside.display(), elsewhere.display()));
    assert_eq!(left_homes(&[], &[], &here, None), None);
    std::fs::remove_dir_all(&dir).unwrap();
}
