//! Tasks: every user reads the task log, the boards and the queue; only the keeper in `ants signer` writes the log and
//! the queue, asked by each ant on its own subject and by each human on its own a token longer, which no ant's or
//! assistant's credentials carry, and by a webhook delivering to a board on a subject naming the board; humans create
//! the buckets and write the boards; an ant follows the queue; the channel manager reads the log, the boards and the
//! teams.

use super::*;

#[test]
fn every_user_reads_the_tasks_and_only_the_keeper_writes_the_log() {
    let human = Permissions::for_user(&p("alice"), Role::Human);
    let ant = Permissions::for_user(&p("dev-a"), Role::Ant);
    let assistant = Permissions::for_assistant(&p("pa"), &p("alice"));
    let keeper = Permissions::for_task_keeper();
    for perms in [&human, &ant, &assistant, &keeper] {
        for bucket in ["KV_ants_tasks", "KV_ants_boards", "KV_ants_task_queue"] {
            assert!(perms.publishes(&format!("$JS.API.DIRECT.GET.{bucket}")), "{bucket} is read");
        }
    }
    for s in ["$KV.ants_tasks.sq.a", "$KV.ants_task_queue.dev-a.sq.a"] {
        assert!(keeper.publishes(s), "the keeper writes {s}");
        for perms in [&human, &ant, &assistant] {
            assert!(!perms.publishes(s), "{s} is the keeper's alone");
        }
    }
    for s in [
        "$KV.ants_boards.sq",
        "$JS.API.STREAM.CREATE.KV_ants_tasks",
        "$JS.API.STREAM.CREATE.KV_ants_boards",
        "$JS.API.STREAM.CREATE.KV_ants_task_queue",
    ] {
        assert!(human.publishes(s), "{s} is a human's");
        assert!(!ant.publishes(s) && !assistant.publishes(s), "{s} is no ant's");
        assert!(!keeper.publishes(s), "{s} is no keeper's");
    }
    // Every reader of the log reads its stream's info, which lists its keys, to read the last record of each.
    for perms in [&human, &ant, &assistant, &keeper] {
        assert!(perms.publishes("$JS.API.STREAM.INFO.KV_ants_tasks"));
    }
    // An assistant reads the other streams' info as the human it serves does; an ant only the queue's, which it
    // follows.
    assert!(
        human.publishes("$JS.API.STREAM.INFO.KV_ants_boards")
            && assistant.publishes("$JS.API.STREAM.INFO.KV_ants_boards")
    );
    assert!(
        !ant.publishes("$JS.API.STREAM.INFO.KV_ants_boards") && ant.publishes("$JS.API.STREAM.INFO.KV_ants_task_queue")
    );
    assert!(!keeper.publishes("$JS.API.STREAM.INFO.KV_ants_task_queue"));
    assert!(!human.publishes("$KV.ants_boards.sq.a"), "a board is one key");
    assert!(!keeper.publishes("$KV.ants_boards.sq"), "the keeper writes no board");
    // The channel manager reads a task, its board and the teams to check an ant's join for the task, and writes none.
    let manager = Permissions::for_channel_manager();
    for bucket in ["KV_ants_tasks", "KV_ants_boards", "KV_ants_teams"] {
        assert!(manager.publishes(&format!("$JS.API.DIRECT.GET.{bucket}")), "{bucket} is read");
    }
    for s in ["$KV.ants_tasks.sq.a", "$KV.ants_boards.sq", "$KV.ants_teams.directory", "$KV.ants_task_queue.dev-a.sq.a"]
    {
        assert!(!manager.publishes(s), "{s} is no channel manager's");
    }
}

#[test]
fn the_task_keeper_reads_only_exact_loss_and_gone_evidence_before_an_interruption() {
    let keeper = Permissions::for_task_keeper();
    let team = Permissions::for_team_keeper();
    for key in ["dev-a.stopping.lost.42", "dev-b.stopping.gone.thread", "dev-a.stopping"] {
        let read = format!("$JS.API.DIRECT.GET.KV_ants_attempts.$KV.ants_attempts.{key}");
        assert!(keeper.publishes(&read));
        assert!(!team.publishes(&read));
        assert!(!keeper.publishes(&format!("$KV.ants_attempts.{key}")));
    }
    for key in ["dev-a.stopping.fences", "dev-a.msg.42"] {
        assert!(!keeper.publishes(&format!("$JS.API.DIRECT.GET.KV_ants_attempts.$KV.ants_attempts.{key}")));
    }
}

#[test]
fn ants_and_humans_ask_the_keeper_each_on_its_own_subject() {
    let human = Permissions::for_user(&p("alice"), Role::Human);
    let ant = Permissions::for_user(&p("dev-a"), Role::Ant);
    let assistant = Permissions::for_assistant(&p("pa"), &p("alice"));
    let keeper = Permissions::for_task_keeper();
    assert!(ant.publishes("ants.taskadm.dev-a") && !ant.publishes("ants.taskadm.dev-b"));
    assert!(!ant.publishes("ants.taskadm.dev-a.person"), "an ant asks as no human");
    assert!(ant.hears("_INBOX.dev-a.taskadm") && !ant.hears("_INBOX.dev-b.taskadm"));
    assert!(assistant.publishes("ants.taskadm.pa"));
    for s in ["ants.taskadm.pa.person", "ants.taskadm.alice.person", "ants.taskadm.alice"] {
        assert!(!assistant.publishes(s), "an assistant asks as the ant it is, not on {s}");
    }
    assert!(human.publishes("ants.taskadm.alice.person") && !human.publishes("ants.taskadm.bob.person"));
    assert!(!human.publishes("ants.taskadm.alice"), "a human asks as no ant");
    assert!(human.hears("_INBOX.alice.taskadm"));
    assert!(!human.publishes("_INBOX.dev-a.taskadm"), "a human answers no task request");
    for s in ["ants.taskadm.dev-a", "ants.taskadm.alice.person"] {
        assert!(keeper.hears(s), "the keeper hears {s}");
        assert!(!keeper.publishes(s), "the keeper asks nothing");
    }
    assert!(keeper.publishes("_INBOX.dev-a.taskadm") && keeper.publishes("_INBOX.alice.taskadm"));
    assert!(keeper.publishes("$JS.API.DIRECT.GET.KV_ants_teams"), "the keeper reads the teams, for the leads");
    assert!(keeper.publishes("$JS.API.DIRECT.GET.KV_ants_humans.$KV.ants_humans.alice"));
    assert!(!keeper.publishes("$JS.API.DIRECT.GET.KV_ants_humans"), "nor the rest of the humans' bucket");
    for observer in [Permissions::for_observer(&p("watch")), Permissions::for_webhook(&p("hook"), &[])] {
        assert!(!observer.publishes("ants.taskadm.watch") && !observer.publishes("ants.taskadm.hook"));
        assert!(!observer.publishes("$JS.API.DIRECT.GET.KV_ants_tasks"));
    }
}

#[test]
fn milestone_reads_are_answered_apart_for_ants_humans_and_web_devices() {
    let human = Permissions::for_user(&p("alice"), Role::Human);
    let web = Permissions::for_web(&p("alice"));
    let ant = Permissions::for_user(&p("dev-a"), Role::Ant);
    let assistant = Permissions::for_assistant(&p("pa"), &p("alice"));
    let keeper = Permissions::for_task_keeper();
    assert!(ant.publishes("ants.taskread.dev-a") && ant.hears("_INBOX.dev-a.taskread"));
    for s in ["ants.taskread.dev-b", "ants.taskread.dev-a.person", "ants.taskread.dev-a.web"] {
        assert!(!ant.publishes(s), "an ant reads as itself, not on {s}");
    }
    assert!(!ant.hears("_INBOX.dev-b.taskread") && !ant.hears("_PERSON.dev-a.taskread"));
    assert!(assistant.publishes("ants.taskread.pa") && assistant.hears("_INBOX.pa.taskread"));
    for s in ["ants.taskread.pa.person", "ants.taskread.alice.person", "ants.taskread.alice"] {
        assert!(!assistant.publishes(s), "an assistant reads as the ant it is, not on {s}");
    }
    assert!(!assistant.hears("_PERSON.pa.taskread") && !assistant.hears("_PERSON.alice.taskread"));
    assert!(human.publishes("ants.taskread.alice.person") && human.hears("_PERSON.alice.taskread"));
    for s in ["ants.taskread.alice", "ants.taskread.alice.web", "ants.taskread.bob.person"] {
        assert!(!human.publishes(s), "a human's CLI reads on its own subject, not on {s}");
    }
    assert!(!human.hears("_PERSON.bob.taskread"));
    assert!(web.publishes("ants.taskread.alice.web") && web.hears("_INBOX.alice.taskread.web"));
    for s in ["ants.taskread.alice.person", "ants.taskread.alice", "ants.taskread.bob.web"] {
        assert!(!web.publishes(s), "a web device reads on its own subject, not on {s}");
    }
    assert!(!web.hears("_PERSON.alice.taskread"), "a web device hears none of its human's CLI replies");
    // It hears its human's whole inbox, the ant route's reply form included: the keeper never answers a human there.
    assert!(web.hears("_INBOX.alice.taskread"));
    for s in ["ants.taskread.dev-a", "ants.taskread.alice.person", "ants.taskread.alice.web"] {
        assert!(keeper.hears(s) && !keeper.publishes(s), "the keeper hears {s} and asks nothing");
    }
    for s in ["_INBOX.dev-a.taskread", "_PERSON.alice.taskread", "_INBOX.alice.taskread.web"] {
        assert!(keeper.publishes(s), "the keeper answers on {s}");
    }
    for s in ["_INBOX.alice.taskread.other", "_INBOX.alice.taskadm.web", "_PERSON.alice.other"] {
        assert!(!keeper.publishes(s), "the keeper answers nothing on {s}");
    }
    for observer in [Permissions::for_observer(&p("watch")), Permissions::for_webhook(&p("hook"), &[])] {
        assert!(!observer.publishes("ants.taskread.watch") && !observer.publishes("ants.taskread.hook"));
    }
}

#[test]
fn an_ant_follows_what_is_due_and_the_tasks_its_waits_are_on_by_ordered_consumers() {
    let ant = Permissions::for_user(&p("dev-a"), Role::Ant);
    let filter = subject::tasks_due(&p("backend"));
    assert!(ant.publishes(&format!("$JS.API.CONSUMER.CREATE.KV_ants_task_queue.next.{filter}")));
    assert!(ant.publishes("$JS.API.CONSUMER.CREATE.KV_ants_task_queue"));
    assert!(ant.publishes("$JS.API.STREAM.INFO.KV_ants_task_queue"));
    assert!(ant.publishes("$JS.API.CONSUMER.CREATE.KV_ants_tasks.next.$KV.ants_tasks.sq.a"), "the log, for its waits");
    assert!(!ant.publishes("$KV.ants_tasks.sq.a"), "which only the keeper writes");
    let human = Permissions::for_user(&p("alice"), Role::Human);
    assert!(!human.publishes("$JS.API.CONSUMER.CREATE.KV_ants_tasks"), "a human reads the log by direct gets");
}

#[test]
fn a_webhook_delivering_to_a_board_asks_the_keeper_only_on_that_board_s_subject() {
    let board: crate::BoardPrefix = "sq".parse().unwrap();
    let hook = Permissions::for_webhook(&p("ci"), &[Destination::Board(board)]);
    assert!(hook.publishes("ants.taskadm.ci.sq.webhook"));
    for s in
        ["ants.taskadm.ci.other.webhook", "ants.taskadm.ci", "ants.taskadm.ci.person", "ants.taskadm.dev-a.sq.webhook"]
    {
        assert!(!hook.publishes(s), "{s}");
    }
    assert!(hook.hears("_INBOX.ci.taskadm"), "the keeper's answer");
    assert!(!hook.publishes("$JS.API.DIRECT.GET.KV_ants_tasks"), "it reads no task");
    assert!(!hook.publishes("$KV.ants_tasks.sq.a") && !hook.publishes("$KV.ants_boards.sq"));
    assert!(Permissions::for_task_keeper().hears("ants.taskadm.ci.sq.webhook"));
    for perms in [Permissions::for_user(&p("dev-a"), Role::Ant), Permissions::for_assistant(&p("pa"), &p("alice"))] {
        assert!(!perms.publishes("ants.taskadm.dev-a.sq.webhook") && !perms.publishes("ants.taskadm.pa.sq.webhook"));
    }
    let human = Permissions::for_user(&p("alice"), Role::Human);
    assert!(!human.publishes("ants.taskadm.alice.sq.webhook"), "a human asks as itself");
}
