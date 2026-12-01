//! Task ids and board prefixes: what they take, their keys in the task log, dotted children and their order.

use super::*;

#[test]
fn task_ids_are_a_board_prefix_a_base_and_up_to_three_child_numbers() {
    for good in ["sq-1rm", "sq-1rm.2", "a1-x.9999.1.10", "sq-0", "abcdefghijklmnop-abcdefghijklmnop"] {
        assert!(good.parse::<TaskId>().is_ok(), "{good} is a task id");
    }
    let bad = [
        "sq",
        "-1rm",
        "sq-",
        "1q-a",
        "s-q-a",
        "Sq-a",
        "sq-A",
        "sq-a.0",
        "sq-a.01",
        "sq-a.10000",
        "sq-a.1.2.3.4",
        "sq-a.",
        "sq-a..1",
        "sq-a_b",
        "abcdefghijklmnopq-a",
        "sq-abcdefghijklmnopq",
    ];
    for bad in bad {
        assert!(bad.parse::<TaskId>().is_err(), "{bad} is no task id");
    }
    assert!("sq".parse::<BoardPrefix>().is_ok());
    for bad in ["", "1sq", "s-q", "SQ", "abcdefghijklmnopq"] {
        assert!(bad.parse::<BoardPrefix>().is_err(), "{bad} is no board prefix");
    }
    let id: TaskId = serde_json::from_str("\"sq-1rm.2\"").unwrap();
    assert_eq!(id, tid("sq-1rm.2"));
    assert!(serde_json::from_str::<TaskId>("\"sq-1rm.0\"").is_err());
}

#[test]
fn a_task_s_key_swaps_its_first_dash_so_a_board_and_a_task_s_children_are_wildcards() {
    let id = tid("sq-1rm.2");
    assert_eq!(id.key(), "sq.1rm.2");
    assert_eq!(TaskId::from_key("sq.1rm.2").unwrap(), id);
    assert!(TaskId::from_key("sq").is_err() && TaskId::from_key("sq.1rm.0").is_err());
    assert_eq!(crate::subject::task_record(&id), "$KV.ants_tasks.sq.1rm.2");
    assert_eq!(id.board().as_str(), "sq");
    assert_eq!(id.base(), "1rm");
    assert_eq!(id.path(), [2]);
    assert_eq!(id.depth(), 1);
    assert_eq!(TaskId::new(&"sq".parse().unwrap(), "1rm").unwrap(), tid("sq-1rm"));
}

#[test]
fn a_dotted_id_is_a_child_of_the_id_without_its_last_number() {
    let parent = tid("sq-1rm");
    let child = parent.child(2).unwrap();
    assert_eq!(child, tid("sq-1rm.2"));
    assert_eq!(child.parent(), Some(parent.clone()));
    assert_eq!(parent.parent(), None);
    assert!(child.is_under(&parent) && parent.is_under(&parent));
    assert!(!tid("sq-1rm2").is_under(&parent) && !parent.is_under(&child));
    assert!(tid("sq-a.1.2.3").child(1).is_err(), "three child numbers at most");
    assert!(parent.child(0).is_err() && parent.child(10_000).is_err());
}

#[test]
fn ids_order_by_board_base_and_child_numbers_as_numbers() {
    let mut ids = [tid("sq-a.10"), tid("sq-b"), tid("ab-z"), tid("sq-a.2"), tid("sq-a"), tid("sq-a.2.1")];
    ids.sort();
    let names: Vec<&str> = ids.iter().map(TaskId::as_str).collect();
    assert_eq!(names, ["ab-z", "sq-a", "sq-a.2", "sq-a.2.1", "sq-a.10", "sq-b"]);
}
