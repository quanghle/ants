//! Round trips of a milestone across two boards through `ants-client`, as every client makes them: its writes asked on
//! the web device's route and its reads on both, a task scoped again refused and one reached along several paths counted once,
//! failed and removed work kept apart under the original commitment, a detail read page by page at one log sequence,
//! the overall readiness agreeing with its boards as the client derives it, and a keeper started on the log answering
//! each read as the one before it.

use std::rc::Rc;

use ants_client::client::milestones::ReadOutcome;
use ants_client::client::{Client, Session};
use ants_client::device::Capabilities;
use ants_client::milestones::{agrees, board_readiness, derive_overall};
use ants_proto::{
    InviteResponse, ListMilestonesQuery, MilestoneBoardSummary, MilestoneId, MilestoneListSnapshot, MilestoneOp,
    MilestoneSnapshot, MilestoneTaskScope, RemovalAction, RemovalTerms, ShowMilestoneQuery,
};
use ants_test_support::NatsTransport;

use super::milestones::{create_ms, keeper, two_boards};
use super::*;

async fn reader(server: &NatsServer, web: bool) -> Client {
    let session = Session {
        human: ants_test_support::human(),
        domain: None,
        account: None,
        name: "test".into(),
        capabilities: Capabilities::all(),
        web,
    };
    let client = Client::new(Rc::new(NatsTransport::new(&server.url, None)), session);
    client.connect().await.unwrap();
    client
}

fn read<T: std::fmt::Debug>(outcome: ReadOutcome<T>) -> T {
    match outcome {
        ReadOutcome::Ok(read) => read,
        ReadOutcome::Denied(denial) => panic!("denied: {denial}"),
    }
}

/// Ask `op` of the keeper as the client's human, expecting it applied.
async fn ask(client: &Client, op: TaskOp) -> TaskOutcome {
    let outcome = client.ask_task(&client.task_request(op)).await.unwrap().expect("an answer");
    assert!(matches!(outcome, TaskOutcome::Applied { .. } | TaskOutcome::MilestoneApplied { .. }), "{outcome:?}");
    outcome
}

async fn task(client: &Client, on: &str, title: &str, deps: Vec<Dependency>) -> TaskId {
    let TaskOp::Create { board, parent, mut draft } = create_on(on, &human(), title, |_| {}).op else { unreachable!() };
    draft.deps = deps;
    let TaskOutcome::Applied { task, .. } = ask(client, TaskOp::Create { board, parent, draft }).await else {
        unreachable!()
    };
    task
}

fn show(m: &MilestoneId, board: Option<&str>, cursor: Option<String>, limit: Option<u32>) -> ShowMilestoneQuery {
    ShowMilestoneQuery {
        milestone: m.clone(),
        board: board.map(|b| b.parse().unwrap()),
        task_scope: MilestoneTaskScope::All,
        cursor,
        limit,
    }
}

fn summaries(shown: &MilestoneSnapshot) -> Vec<MilestoneBoardSummary> {
    shown.boards.iter().map(|b| b.summary.clone()).collect()
}

fn without_as_of(value: &impl serde::Serialize) -> serde_json::Value {
    let mut value = serde_json::to_value(value).unwrap();
    value.as_object_mut().unwrap().remove("as_of");
    value
}

/// A milestone of sq that hb joins, written on `client`.
async fn joined(client: &Client) -> MilestoneId {
    let TaskOutcome::MilestoneApplied { milestone: m, .. } =
        ask(client, TaskOp::Milestone(create_ms("Launch", "sq", None))).await
    else {
        unreachable!()
    };
    let hb: BoardPrefix = "hb".parse().unwrap();
    ask(client, TaskOp::Milestone(MilestoneOp::Invite { milestone: m.clone(), board: hb.clone() })).await;
    let accept = MilestoneOp::Respond {
        milestone: m.clone(),
        board: hb,
        response: InviteResponse::Accept,
        release_version: None,
        local_owner: None,
        reason: None,
    };
    ask(client, TaskOp::Milestone(accept)).await;
    m
}

/// sq's rows of `m` read two at a time, each page at `whole`'s log sequence and overall.
async fn paged(client: &Client, m: &MilestoneId, whole: &MilestoneSnapshot) -> Vec<TaskId> {
    let (mut rows, mut cursor) = (Vec::new(), None);
    loop {
        let page = read(client.milestone(show(m, Some("sq"), cursor, Some(2))).await.unwrap());
        assert_eq!(page.log_seq, whole.log_seq);
        assert_eq!(page.overall, whole.overall, "a filtered detail keeps the whole milestone's overall");
        let board = &page.boards[0];
        assert_eq!(board.tasks_total, whole.boards[0].tasks_total);
        assert!(board.tasks.len() <= 2);
        rows.extend(board.tasks.iter().map(|t| t.id.clone()));
        cursor = board.next_cursor.clone();
        if cursor.is_none() {
            return rows;
        }
    }
}

#[tokio::test]
async fn a_milestone_across_two_boards_round_trips_through_the_client_as_every_client_reads_it() {
    let Some(server) = NatsServer::start() else { return };
    let js = two_boards(&server).await;
    let (client, _) = bus::connect(&server.url, None, None, &ants_test_support::human(), "test").await.unwrap();
    let serving = tokio::spawn(serve(client.clone(), js.clone(), None, None));
    let web = reader(&server, true).await;
    let cli = reader(&server, false).await;

    // Written from the web device: a milestone of sq that hb joins.
    let m = joined(&web).await;

    // `shared` blocks work on both boards, and `last` waits on it directly and through `ours`: several paths to one
    // task.
    let shared = task(&web, "sq", "Shared", Vec::new()).await;
    let blocks = |on: &TaskId| Dependency { kind: DepKind::Blocks, on: on.clone() };
    let ours = task(&web, "sq", "Ours", vec![blocks(&shared)]).await;
    let theirs = task(&web, "hb", "Theirs", vec![blocks(&shared)]).await;
    let last = task(&web, "sq", "Last", vec![blocks(&shared), blocks(&ours)]).await;
    let failing = task(&web, "sq", "Failing", Vec::new()).await;
    let dropped = task(&web, "sq", "Dropped", Vec::new()).await;
    let scope = |tasks: Vec<TaskId>, blocker| {
        TaskOp::Milestone(MilestoneOp::ScopeAdd { milestone: m.clone(), tasks, blocker, reason: None })
    };
    let sq_tasks = vec![shared.clone(), ours.clone(), last.clone(), failing.clone(), dropped.clone()];
    ask(&web, scope(sq_tasks, true)).await;
    let again = web.ask_task(&web.task_request(scope(vec![shared.clone()], true))).await.unwrap();
    assert!(matches!(again, Some(TaskOutcome::Refused { refusal: TaskRefusal::Invalid { .. } })), "{again:?}");
    ask(&web, scope(vec![theirs.clone()], false)).await;

    // Activation fixes the original commitment; dispatch does not follow milestones yet, so a keeper of tests does it.
    let activate =
        TaskRequest::new(&human(), TaskOp::Milestone(MilestoneOp::Activate { milestone: m.clone(), reason: None }));
    let activated = keeper(&js).await.answer(&activate).await.unwrap();
    assert!(matches!(activated, TaskOutcome::MilestoneApplied { .. }), "{activated:?}");

    let list = read(cli.milestones(ListMilestonesQuery::default()).await.unwrap());
    let item = &list.milestones[0];
    let counts: Vec<_> =
        item.boards.iter().map(|b| (b.board.as_str(), b.counts.original_committed, b.counts.remaining_open)).collect();
    assert_eq!(counts, [("hb", 1, 1), ("sq", 5, 5)], "a task asked twice or reached along several paths counts once");
    assert_eq!(item.overall.counts.original_committed, 6);

    // One task fails, another leaves the scope by a removal previewed through the client.
    let failed = TaskChange::closed(Resolution::Failed, "could not", None);
    ask(&web, TaskOp::Change { task: failing.clone(), change: failed }).await;
    let completed = |list: &MilestoneListSnapshot| {
        let item = &list.milestones[0];
        let sq = item.boards.iter().find(|b| b.board.as_str() == "sq").unwrap();
        (sq.counts.completed_from_original, item.overall.counts.completed_from_original)
    };
    let before_removal = completed(&read(cli.milestones(ListMilestonesQuery::default()).await.unwrap()));
    let preview = read(web.removal_preview(&m, std::slice::from_ref(&dropped), false).await.unwrap());
    let removal = RemovalTerms {
        reason: "not this time".into(),
        preview_digest: preview.preview_digest,
        request_exclusion: false,
        approvals: Default::default(),
        candidate_decisions: Default::default(),
        action: RemovalAction::ScopeOnly,
        follow_ups: Vec::new(),
    };
    let remove = MilestoneOp::RemoveTasks { milestone: m.clone(), tasks: vec![dropped.clone()], removal };
    ask(&web, TaskOp::Milestone(remove)).await;

    let mut seen = Vec::new();
    for reader in [&cli, &web] {
        let list = read(reader.milestones(ListMilestonesQuery::default()).await.unwrap());
        let item = &list.milestones[0];
        let sq_board = item.boards.iter().find(|b| b.board.as_str() == "sq").unwrap();
        let sq = &sq_board.counts;
        assert_eq!(sq.original_committed, 5, "the original commitment keeps its denominator");
        assert_eq!((sq.failed_not_delivered, sq.removed_from_original, sq.remaining_open), (1, 1, 3));
        assert_eq!(completed(&list), before_removal, "a removal never raises completion");
        assert!(agrees(&item.overall, &item.boards), "a list's overall is its boards'");
        let derived = derive_overall(&item.boards);
        assert_eq!((derived.ready, &derived.not_ready_boards), (item.overall.ready, &item.overall.not_ready_boards));
        assert!(!item.overall.ready, "open blockers on sq");
        assert!(board_readiness(sq_board).starts_with("not ready"), "{}", board_readiness(sq_board));

        let shown = read(reader.milestone(show(&m, None, None, None)).await.unwrap());
        assert!(agrees(&shown.overall, &summaries(&shown)), "an unfiltered detail's overall is its boards'");
        assert_eq!(shown.overall, item.overall, "a list and a detail agree");
        seen.push((without_as_of(&list), without_as_of(&shown)));
    }
    assert_eq!(seen[0].1["boards"], seen[1].1["boards"], "both routes read the same rows");

    // sq's rows page by page, each at the log sequence of the first, together the whole board.
    let whole = read(cli.milestone(show(&m, Some("sq"), None, None)).await.unwrap());
    let rows = paged(&cli, &m, &whole).await;
    assert_eq!(rows, whole.boards[0].tasks.iter().map(|t| t.id.clone()).collect::<Vec<_>>());
    assert!(rows.len() > 2, "{rows:?}");

    // A keeper started on the log answers each read as the one before it.
    serving.abort();
    _ = serving.await;
    let serving = tokio::spawn(serve(client.clone(), js.clone(), None, None));
    // A read is asked once, so first wait for the new keeper's answer to a repeated request: by then it subscribed to
    // the reads, on the connection the old one unsubscribed on. The refusal writes nothing.
    let barrier = web.ask_task(&web.task_request(scope(vec![shared.clone()], true))).await.unwrap();
    assert!(matches!(barrier, Some(TaskOutcome::Refused { refusal: TaskRefusal::Invalid { .. } })), "{barrier:?}");
    for (reader, (list, shown)) in [&cli, &web].into_iter().zip(&seen) {
        let again = read(reader.milestones(ListMilestonesQuery::default()).await.unwrap());
        assert_eq!(&without_as_of(&again), list);
        let again = read(reader.milestone(show(&m, None, None, None)).await.unwrap());
        assert_eq!(&without_as_of(&again), shown);
    }
    serving.abort();
}
